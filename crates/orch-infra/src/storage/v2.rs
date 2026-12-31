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

#[cfg(any(test, feature = "test-support"))]
pub use native::{DiskBinding, DiskLease, DiskRestart, DiskSession, PublishPoint};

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
use order::{Key, check_filter, check_sort, key, matches};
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
    #[cfg(any(test, feature = "test-support"))]
    restart: native::DiskRestart,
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
    #[cfg(any(test, feature = "test-support"))]
    #[serde(default, skip_serializing_if = "native::DiskRestart::is_empty")]
    restart: native::DiskRestart,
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
    #[cfg(any(test, feature = "test-support"))]
    native: Option<native::Native>,
}

impl FileStorage {
    pub fn new(root: impl Into<PathBuf>) -> Self {
        Self {
            root: root.into(),
            retry_blobs: None,
            retry_admission: Default::default(),
            writer: Arc::default(),
            cursors: Arc::default(),
            #[cfg(any(test, feature = "test-support"))]
            native: None,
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
        #[cfg(any(test, feature = "test-support"))]
        if self.native.is_some() {
            return Err(StoreError::StaleEpoch);
        }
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
        #[cfg(any(test, feature = "test-support"))]
        restart: document.restart,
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
    #[cfg(any(test, feature = "test-support"))]
    project
        .restart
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
        #[cfg(any(test, feature = "test-support"))]
        restart: project.restart.clone(),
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

/// One file snapshot with the deadline read a scheduler tick needs, the file
/// reference's side of [`crate::sqlite::SqliteTickSnapshot`]. Test support: the
/// product ticks on SQLite alone.
#[cfg(any(test, feature = "test-support"))]
pub struct FileTickSnapshot(Session);

#[cfg(any(test, feature = "test-support"))]
impl FileTickSnapshot {
    /// The snapshot itself, for every other read of the tick.
    pub fn rows(&self) -> &dyn ReadSnapshot {
        &self.0
    }

    /// One page of the retry deadlines of the loaded project, without
    /// resolving a diagnostic.
    pub async fn retry_deadlines(
        &self,
        after: Option<&RetryCursor>,
        limit: usize,
    ) -> Result<crate::sqlite::RetryDeadlinePage> {
        let rows = self.0.project.retries.clone();
        let after = after.cloned();
        blocking(move || rows.deadlines(after.as_ref(), limit)).await
    }
}

#[cfg(any(test, feature = "test-support"))]
impl FileStorage {
    /// [`Storage::read`], keeping the concrete snapshot.
    pub async fn read_tick(&self, caller: Caller) -> Result<FileTickSnapshot> {
        Ok(FileTickSnapshot(self.session(caller).await?))
    }
}

impl FileStorage {
    /// The private copy of one project that a read holds.
    async fn session(&self, caller: Caller) -> Result<Session> {
        let dir = self.project_dir(&caller.project);
        let root = self.root.clone();
        let cursors = self.cursors.clone();
        let retry_blobs = self.retry_blobs.clone();
        let retry_admission = self.retry_admission.clone();
        blocking(move || {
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
                #[cfg(any(test, feature = "test-support"))]
                native: None,
                #[cfg(any(test, feature = "test-support"))]
                issued: None,
            })
        })
        .await
    }
}

#[async_trait]
impl Storage for FileStorage {
    async fn read(&self, caller: Caller) -> Result<Box<dyn ReadSnapshot>> {
        Ok(Box::new(self.session(caller).await?))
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
        #[cfg(any(test, feature = "test-support"))]
        let custody = self.native.as_ref().map(|n| n.data.clone());
        #[cfg(any(test, feature = "test-support"))]
        let native_state = self.native.as_ref().map(|n| n.state.clone());
        blocking(move || {
            let _gate = gate;
            #[cfg(any(test, feature = "test-support"))]
            let _custody = custody;
            #[cfg(any(test, feature = "test-support"))]
            let _fence_scope = native::FenceScope::new();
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
                #[cfg(any(test, feature = "test-support"))]
                native: native_state,
                #[cfg(any(test, feature = "test-support"))]
                issued: None,
            };
            #[cfg(any(test, feature = "test-support"))]
            native::capture(&session);
            work(&mut session)?;
            #[cfg(any(test, feature = "test-support"))]
            let fence = native::take_fence();
            #[cfg(any(test, feature = "test-support"))]
            native::probe(&session, PublishPoint::AfterWork);
            #[cfg(any(test, feature = "test-support"))]
            let _publication = native::publication(fence.as_ref())?;
            if session.dirty {
                persist(&dir, &session.project)?;
            }
            #[cfg(any(test, feature = "test-support"))]
            native::published(&mut session);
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
    /// Set only on a write of a native instance; a read or a plain write has none.
    #[cfg(any(test, feature = "test-support"))]
    native: Option<Arc<native::State>>,
    /// The session this unit of work began, until its publication activates it.
    #[cfg(any(test, feature = "test-support"))]
    issued: Option<orch_core::store::leases::restart::RestartSession>,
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
        check_filter(filter)?;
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

impl orch_core::store::expiry::ExpiryRead for Session {}
impl orch_core::store::expiry::ExpiryWrite for Session {}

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
    async fn read_lease_page(&self, after: Option<&str>, limit: usize) -> Result<Vec<Lease>> {
        self.project.leases.page(after, limit)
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

    #[cfg(any(test, feature = "test-support"))]
    fn begin_restart_session(
        &mut self,
    ) -> Result<orch_core::store::leases::restart::RestartSession> {
        self.native_begin()
    }
    #[cfg(any(test, feature = "test-support"))]
    fn get_restart_session(
        &self,
    ) -> Result<Option<orch_core::store::leases::restart::RestartSession>> {
        self.native_session()
    }
    #[cfg(any(test, feature = "test-support"))]
    fn get_restart_binding(
        &self,
        task: &str,
    ) -> Result<Option<orch_core::store::leases::restart::RestartBinding>> {
        self.native_binding(task)
    }
    #[cfg(any(test, feature = "test-support"))]
    fn reserve_restart_binding(
        &mut self,
        session: &orch_core::store::leases::restart::RestartSession,
        lease: &Lease,
        evidence: &orch_core::store::leases::restart::ExecutionIdentity,
    ) -> Result<()> {
        self.native_reserve(session, lease, evidence)
    }
    #[cfg(any(test, feature = "test-support"))]
    fn renew_restart_binding(
        &mut self,
        current: &orch_core::store::leases::restart::RestartSession,
        lease: &Lease,
        evidence: &orch_core::store::leases::restart::ExecutionIdentity,
        now_ms: i64,
    ) -> Result<Lease> {
        self.native_renew(current, lease, evidence, now_ms)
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
    fn retry_point(&self, task: &str) -> Result<Option<(i64, Option<DiagnosticClass>)>> {
        self.project.retries.point(task)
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

/// The native restart authority of the file reference (E330 L1). One instance,
/// built over the held [`DataDir`], issues the restart session, binds
/// supervised identities beside the lease writes and publishes them through one
/// rename, with a commit fence a stop latch can refuse. It exists for tests and
/// `test-support` only: nothing here is compiled into a product build, and an
/// instance made by [`FileStorage::new`] keeps every refusing default.
///
/// What it does not claim: the rename is not a crash-durable commit (R17), so no
/// ambiguity is physical; history is scoped to the one project the instance is
/// bound to; and reattach and peer close stay refused.
#[cfg(any(test, feature = "test-support"))]
mod native {
    use std::cell::RefCell;
    use std::collections::BTreeSet;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::{MutexGuard, OnceLock, Weak};

    use orch_core::store::leases::LEASE_MS;
    use orch_core::store::leases::restart::{ExecutionIdentity, RestartBinding, RestartSession};
    use orch_core::store::{Principal, StorageExt};

    use super::*;
    use crate::clock::RestartElapsed;
    use crate::data_dir::DataDir;

    const HEX16: [char; 16] = [
        '0', '1', '2', '3', '4', '5', '6', '7', '8', '9', 'a', 'b', 'c', 'd', 'e', 'f',
    ];
    /// The draws an identity gets before the begin gives up.
    const IDENTITY_DRAWS: usize = 4;

    /// Where a probe is called inside one native write. Both points are on the
    /// blocking thread, in the closure that owns the writer gate and the custody.
    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    pub enum PublishPoint {
        /// The callback returned `Ok`; the commit fence is not yet taken.
        AfterWork,
        /// The rename returned `Ok`; the fence (if armed) is still held and the
        /// session is not yet active.
        Renamed,
    }

    type Probe = Arc<dyn Fn(PublishPoint) + Send + Sync>;

    /// Built by [`FileStorage::native`]. `data` is the custody: a write clones it
    /// into its blocking closure, so the lock outlives a caller that stopped
    /// waiting.
    pub(super) struct Native {
        pub(super) data: Arc<DataDir>,
        pub(super) state: Arc<State>,
    }

    pub(super) struct State {
        file_root: PathBuf,
        /// Identity of the lock only. It never prolongs the custody.
        data: Weak<DataDir>,
        slot: Mutex<Slot>,
        probe: Option<Probe>,
    }

    #[derive(Default)]
    struct Slot {
        /// Bound by the first published begin; every later call must be this project's.
        project: Option<String>,
        /// Set only inside the writing closure, after the rename returned `Ok`.
        active: Option<RestartSession>,
    }

    impl State {
        /// The session this instance activated, if any.
        #[cfg(test)]
        pub(super) fn active_session(&self) -> Option<RestartSession> {
            self.slot
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .active
                .clone()
        }

        fn call(&self, point: PublishPoint) {
            if let Some(probe) = &self.probe {
                probe(point);
            }
        }
    }

    /// One begin per held lock, ever: a failed begin burns it too, as on SQLite.
    static STARTED: OnceLock<Mutex<Vec<Weak<DataDir>>>> = OnceLock::new();
    /// Live native instances, so one root never has two writers.
    static NATIVE: OnceLock<Mutex<Vec<Weak<State>>>> = OnceLock::new();

    #[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    pub struct DiskSession {
        pub sequence: i64,
        pub identity: String,
        pub lineage: String,
        pub previous: Option<i64>,
    }

    #[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    pub struct DiskLease {
        pub task: String,
        pub agent: String,
        pub run: String,
        pub lineage: String,
        pub epoch: u64,
        pub expires_at: i64,
    }

    #[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    pub struct DiskBinding {
        pub lease: DiskLease,
        pub session: i64,
        pub evidence: ExecutionIdentity,
    }

    /// The restart state of one project document. `head` names a history
    /// sequence, as `restart_head` names `restart_sessions` on SQLite. Only the
    /// whole record may be absent (the compatibility default on the document's
    /// field): a record that is present must carry both collections, so a lost
    /// `bindings` or `history` fails the load instead of reading as empty and
    /// being written back as such.
    #[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    pub struct DiskRestart {
        #[serde(default)]
        pub head: Option<i64>,
        pub history: Vec<DiskSession>,
        pub bindings: BTreeMap<String, DiskBinding>,
    }

    impl DiskSession {
        pub fn session(&self) -> RestartSession {
            RestartSession {
                sequence: self.sequence,
                identity: self.identity.clone(),
                lineage: self.lineage.clone(),
                previous: self.previous,
            }
        }
    }

    impl DiskLease {
        fn of(lease: &Lease) -> Self {
            Self {
                task: lease.task.clone(),
                agent: lease.agent.clone(),
                run: lease.run.clone(),
                lineage: lease.lineage.clone(),
                epoch: lease.epoch,
                expires_at: lease.expires_at,
            }
        }

        pub fn lease(&self) -> Lease {
            Lease {
                task: self.task.clone(),
                agent: self.agent.clone(),
                run: self.run.clone(),
                lineage: self.lineage.clone(),
                epoch: self.epoch,
                expires_at: self.expires_at,
            }
        }
    }

    impl DiskBinding {
        pub fn binding(&self) -> RestartBinding {
            RestartBinding {
                lease: self.lease.lease(),
                session: self.session,
                evidence: self.evidence.clone(),
            }
        }
    }

    impl DiskRestart {
        pub fn is_empty(&self) -> bool {
            self.head.is_none() && self.history.is_empty() && self.bindings.is_empty()
        }

        /// The session `head` names, which a validated document keeps last.
        pub fn head_session(&self) -> Option<RestartSession> {
            let head = self.head?;
            self.history
                .iter()
                .find(|session| session.sequence == head)
                .map(DiskSession::session)
        }

        /// Fail closed: a document that breaks any of these was not written by
        /// this module, and a later write would turn it into loss.
        pub(super) fn validate(&self) -> std::result::Result<(), String> {
            let mut identities = BTreeSet::new();
            for (index, session) in self.history.iter().enumerate() {
                let number = i64::try_from(index + 1)
                    .map_err(|_| "restart history is too long".to_owned())?;
                if session.sequence != number {
                    return Err(format!(
                        "restart session {} is out of sequence",
                        session.sequence
                    ));
                }
                let previous = (index > 0).then_some(index as i64);
                if session.previous != previous {
                    return Err(format!(
                        "restart session {number} does not follow its predecessor"
                    ));
                }
                if session.identity.len() != 32
                    || !session
                        .identity
                        .bytes()
                        .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
                {
                    return Err(format!("restart session {number} has no valid identity"));
                }
                if !identities.insert(session.identity.as_str()) {
                    return Err(format!("restart session {number} repeats an identity"));
                }
                if session.lineage.is_empty() {
                    return Err(format!("restart session {number} has no lineage"));
                }
            }
            if self.head != self.history.last().map(|session| session.sequence) {
                return Err("the restart head is not the last session".into());
            }
            let head = self.head.unwrap_or(0);
            for (task, binding) in &self.bindings {
                if *task != binding.lease.task {
                    return Err(format!("the restart binding of {task} names another task"));
                }
                if binding.session < 1 || binding.session > head {
                    return Err(format!("the restart binding of {task} is past the head"));
                }
                if !matches!(binding.evidence, ExecutionIdentity::Local { .. }) {
                    return Err(format!(
                        "the restart binding of {task} is not local evidence"
                    ));
                }
            }
            Ok(())
        }
    }

    /// The next sequence after `prior`: 1 for the first, or one past the last.
    pub(super) fn next_sequence(prior: Option<i64>) -> Result<i64> {
        prior.map_or(Ok(1), |sequence| {
            sequence.checked_add(1).ok_or(StoreError::CounterExhausted)
        })
    }

    /// A 32-hex identity that no earlier session carries, from at most
    /// [`IDENTITY_DRAWS`] draws.
    pub(super) fn draw_identity(
        history: &[DiskSession],
        mut draw: impl FnMut() -> String,
    ) -> Result<String> {
        for _ in 0..IDENTITY_DRAWS {
            let identity = draw();
            if !history.iter().any(|session| session.identity == identity) {
                return Ok(identity);
            }
        }
        Err(StoreError::Backend(Error::other(
            "cannot draw a restart identity that is not in the history",
        )))
    }

    /// Every check of an active session but the document: the Owner principal,
    /// the project this instance is bound to, the session this unit began or this
    /// instance activated, the head of the document this unit loaded, and the
    /// lineage this unit read.
    fn check_active(
        state: &State,
        caller: &Caller,
        head: Option<RestartSession>,
        lineage: &str,
        issued: Option<&RestartSession>,
        session: &RestartSession,
    ) -> Result<()> {
        if !matches!(caller.principal, Principal::Owner { .. }) {
            return Err(StoreError::StaleEpoch);
        }
        let slot = state.slot.lock().map_err(|_| StoreError::StaleEpoch)?;
        let bound = slot.project.as_deref();
        let known = if issued == Some(session) {
            bound.is_none_or(|project| project == caller.project)
        } else {
            bound == Some(caller.project.as_str()) && slot.active.as_ref() == Some(session)
        };
        if !known || head.as_ref() != Some(session) || lineage != session.lineage {
            return Err(StoreError::StaleEpoch);
        }
        Ok(())
    }

    /// Only a verified local process can be bound. Both peer forms refuse first.
    fn local_evidence(evidence: &ExecutionIdentity) -> Result<()> {
        if !matches!(evidence, ExecutionIdentity::Local { .. }) {
            return Err(StoreError::StaleEpoch);
        }
        crate::clock::verify_execution(evidence).map_err(|_| StoreError::StaleEpoch)
    }

    impl Session {
        fn owner_state(&self) -> Result<&Arc<State>> {
            match (&self.native, &self.caller.principal) {
                (Some(state), Principal::Owner { .. }) => Ok(state),
                _ => Err(StoreError::StaleEpoch),
            }
        }

        /// [`Session::owner_state`], and once the instance is bound to a project,
        /// only that project: the reads of another project's document are refused,
        /// not answered as empty. An instance that is not yet bound answers every
        /// Owner, as no session exists to protect.
        fn bound_state(&self) -> Result<&Arc<State>> {
            let state = self.owner_state()?;
            let slot = state.slot.lock().map_err(|_| StoreError::StaleEpoch)?;
            match slot.project.as_deref() {
                Some(project) if project != self.caller.project => Err(StoreError::StaleEpoch),
                _ => Ok(state),
            }
        }

        fn active(&self, session: &RestartSession) -> Result<()> {
            check_active(
                self.owner_state()?,
                &self.caller,
                self.project.restart.head_session(),
                &self.lineage,
                self.issued.as_ref(),
                session,
            )
        }

        /// The stored lease, equal to `lease` in every field and current.
        fn exact_lease(&self, lease: &Lease) -> Result<()> {
            self.project.leases.check(
                &self.caller,
                &self.lineage,
                By::Task(&lease.task),
                &lease.lineage,
                lease.epoch,
            )?;
            if self.project.leases.by_task(&lease.task).as_ref() != Some(lease) {
                return Err(StoreError::StaleEpoch);
            }
            Ok(())
        }

        /// A refused operation changes nothing, even when the callback catches
        /// the refusal and commits the rest.
        fn atomically<T>(&mut self, operation: impl FnOnce(&mut Self) -> Result<T>) -> Result<T> {
            let saved = self.project.clone();
            let was_dirty = self.dirty;
            let result = operation(self);
            if result.is_err() {
                self.project = saved;
                self.dirty = was_dirty;
            }
            result
        }

        pub(super) fn native_begin(&mut self) -> Result<RestartSession> {
            let state = self.owner_state()?.clone();
            {
                let mut started = STARTED
                    .get_or_init(Default::default)
                    .lock()
                    .map_err(|_| StoreError::StaleEpoch)?;
                started.retain(|weak| weak.strong_count() > 0);
                if started.iter().any(|weak| weak.ptr_eq(&state.data)) {
                    return Err(StoreError::StaleEpoch);
                }
                // Burned even when the publication fails: starting again takes a
                // new lock, never a second incarnation on this one.
                started.push(state.data.clone());
            }
            // A session needs a lineage, and a document that carries an empty one
            // is refused at its next load: nothing is staged, so nothing is published.
            if self.lineage.is_empty() {
                return Err(StoreError::Backend(Error::other(
                    "the daemon lineage is empty, so no restart session can be issued",
                )));
            }
            let history = &self.project.restart.history;
            let prior = history.last().map(|session| session.sequence);
            let sequence = next_sequence(prior)?;
            let identity = draw_identity(history, || nanoid::nanoid!(32, &HEX16))?;
            let session = DiskSession {
                sequence,
                identity,
                lineage: self.lineage.clone(),
                previous: prior,
            };
            let issued = session.session();
            self.project.restart.history.push(session);
            self.project.restart.head = Some(sequence);
            self.dirty = true;
            self.issued = Some(issued.clone());
            Ok(issued)
        }

        pub(super) fn native_session(&self) -> Result<Option<RestartSession>> {
            self.bound_state()?;
            Ok(self.project.restart.head_session())
        }

        pub(super) fn native_binding(&self, task: &str) -> Result<Option<RestartBinding>> {
            self.bound_state()?;
            Ok(self
                .project
                .restart
                .bindings
                .get(task)
                .map(DiskBinding::binding))
        }

        pub(super) fn native_reserve(
            &mut self,
            session: &RestartSession,
            lease: &Lease,
            evidence: &ExecutionIdentity,
        ) -> Result<()> {
            self.atomically(|this| {
                this.active(session)?;
                local_evidence(evidence)?;
                this.exact_lease(lease)?;
                if let Some(bound) = this.project.restart.bindings.get(&lease.task)
                    && bound.lease.lineage == lease.lineage
                    && bound.lease.epoch == lease.epoch
                {
                    // An identical retry is inert; anything else is a second
                    // identity for one lease.
                    return if bound.lease.lease() == *lease
                        && bound.session == session.sequence
                        && bound.evidence == *evidence
                    {
                        Ok(())
                    } else {
                        Err(StoreError::StaleEpoch)
                    };
                }
                this.project.restart.bindings.insert(
                    lease.task.clone(),
                    DiskBinding {
                        lease: DiskLease::of(lease),
                        session: session.sequence,
                        evidence: evidence.clone(),
                    },
                );
                this.dirty = true;
                Ok(())
            })
        }

        pub(super) fn native_renew(
            &mut self,
            current: &RestartSession,
            lease: &Lease,
            evidence: &ExecutionIdentity,
            now_ms: i64,
        ) -> Result<Lease> {
            self.atomically(|this| {
                this.active(current)?;
                local_evidence(evidence)?;
                this.exact_lease(lease)?;
                let bound = this
                    .project
                    .restart
                    .bindings
                    .get(&lease.task)
                    .ok_or(StoreError::StaleEpoch)?;
                if bound.session != current.sequence
                    || bound.lease.lease() != *lease
                    || bound.evidence != *evidence
                {
                    return Err(StoreError::StaleEpoch);
                }
                // The expiry is computed before the lease or the binding moves.
                now_ms
                    .checked_add(LEASE_MS)
                    .ok_or(StoreError::CounterExhausted)?;
                let renewed = this.project.leases.renew(
                    &this.caller,
                    &this.lineage,
                    &lease.task,
                    (&lease.lineage, lease.epoch),
                    now_ms,
                )?;
                if let Some(bound) = this.project.restart.bindings.get_mut(&lease.task) {
                    bound.lease = DiskLease::of(&renewed);
                }
                this.dirty = true;
                Ok(renewed)
            })
        }
    }

    impl FileStorage {
        /// A native instance over the held lock. It stores below the lock's own
        /// `file-native` directory, so no root is chosen by the caller, and it
        /// refuses while another live native instance has that root.
        pub fn native(data: &Arc<DataDir>) -> Result<Self> {
            Self::construct(data, None)
        }

        /// [`FileStorage::native`] with a probe called at each [`PublishPoint`]
        /// of every write, on the blocking thread.
        pub fn native_with_probe(
            data: &Arc<DataDir>,
            probe: impl Fn(PublishPoint) + Send + Sync + 'static,
        ) -> Result<Self> {
            Self::construct(data, Some(Arc::new(probe)))
        }

        fn construct(data: &Arc<DataDir>, probe: Option<Probe>) -> Result<Self> {
            let file_root = data.database_path().with_file_name("file-native");
            let state = Arc::new(State {
                file_root: file_root.clone(),
                data: Arc::downgrade(data),
                slot: Mutex::default(),
                probe,
            });
            let mut live = NATIVE
                .get_or_init(Default::default)
                .lock()
                .map_err(|_| StoreError::StaleEpoch)?;
            live.retain(|weak| weak.strong_count() > 0);
            if live
                .iter()
                .filter_map(Weak::upgrade)
                .any(|other| other.file_root == file_root)
            {
                return Err(StoreError::StaleEpoch);
            }
            live.push(Arc::downgrade(&state));
            drop(live);
            let mut storage = Self::new(file_root);
            storage.native = Some(Native {
                data: data.clone(),
                state,
            });
            Ok(storage)
        }

        /// Arm the commit fence of the write whose callback is running on this
        /// thread. The write takes `publish`, re-reads `latch` under it and holds
        /// `publish` through the rename and the activation; a set latch refuses
        /// the write with `StaleEpoch`, sets `refused` and publishes nothing. A
        /// publisher stores `latch` only while holding `publish`. Nothing outlives
        /// the write, and a call from any other thread is never read.
        pub fn arm_commit_fence(
            publish: Arc<Mutex<()>>,
            latch: Arc<AtomicBool>,
            refused: Arc<AtomicBool>,
        ) {
            FENCE.with(|slot| {
                *slot.borrow_mut() = Some(Fence {
                    publish,
                    latch,
                    refused,
                });
            });
        }

        /// The elapsed observation for the session this instance published and
        /// holds. A string or a session from another instance cannot mint one.
        pub async fn restart_elapsed(
            &self,
            caller: Caller,
            session: &RestartSession,
        ) -> Result<RestartElapsed> {
            self.elapsed_for(caller, session, RestartElapsed::new).await
        }

        /// The same checks as [`FileStorage::restart_elapsed`], over a scripted
        /// byte source below the real guard.
        pub async fn restart_elapsed_with_source(
            &self,
            caller: Caller,
            session: &RestartSession,
            source: Box<dyn crate::clock::ElapsedSource>,
        ) -> Result<RestartElapsed> {
            self.elapsed_for(caller, session, move |session| {
                RestartElapsed::with_source(session, source)
            })
            .await
        }

        /// One read-only write: the callback changes nothing, so no document is
        /// written, and everything else is a write's own settlement (the writer
        /// gate, the custody, the fence scope and the `AfterWork` cut). The check
        /// is the one reserve and renew run, over the lineage and the head this
        /// write's one load captured: no second read of the lineage can answer
        /// for another one.
        async fn elapsed_for(
            &self,
            caller: Caller,
            session: &RestartSession,
            build: impl FnOnce(&RestartSession) -> std::io::Result<RestartElapsed> + Send + 'static,
        ) -> Result<RestartElapsed> {
            if self.native.is_none() {
                return Err(StoreError::StaleEpoch);
            }
            let expected = session.clone();
            self.transaction(caller, Lane::Entities, move |_| {
                captured_active(&expected)?;
                build(&expected).map_err(|_| StoreError::StaleEpoch)
            })
            .await
        }

        /// The restart state as the document holds it, read independently of any
        /// session, native or plain, and validated as every load is.
        pub async fn restart_readback(&self, caller: Caller) -> Result<DiskRestart> {
            let dir = self.project_dir(&caller.project);
            blocking(move || Ok(load(&dir, &caller.project)?.restart)).await
        }
    }

    pub(super) struct Fence {
        publish: Arc<Mutex<()>>,
        latch: Arc<AtomicBool>,
        refused: Arc<AtomicBool>,
    }

    thread_local! {
        // A write runs on one blocking thread at a time. `FenceScope` clears the
        // slot when a write starts and when it leaves, however it leaves.
        static FENCE: RefCell<Option<Fence>> = const { RefCell::new(None) };
    }

    pub(super) struct FenceScope;

    impl FenceScope {
        pub(super) fn new() -> Self {
            Self::clear();
            Self
        }

        fn clear() {
            let _ = FENCE.try_with(|slot| slot.borrow_mut().take());
            let _ = CAPTURED.try_with(|slot| slot.borrow_mut().take());
        }
    }

    impl Drop for FenceScope {
        fn drop(&mut self) {
            Self::clear();
        }
    }

    /// What [`check_active`] needs of the session a write loaded, taken once when
    /// the write starts. A callback has only the unit-of-work port, so a
    /// read-only unit reaches that session's lineage and head through this, never
    /// by reading the lineage again.
    struct Captured {
        state: Arc<State>,
        caller: Caller,
        head: Option<RestartSession>,
        lineage: String,
    }

    thread_local! {
        // Set and cleared by the write that owns the thread, as `FENCE` is.
        static CAPTURED: RefCell<Option<Captured>> = const { RefCell::new(None) };
    }

    /// Called by a write after its one load, before its callback runs.
    pub(super) fn capture(session: &Session) {
        let Some(state) = &session.native else {
            return;
        };
        let captured = Captured {
            state: state.clone(),
            caller: session.caller.clone(),
            head: session.project.restart.head_session(),
            lineage: session.lineage.clone(),
        };
        CAPTURED.with(|slot| *slot.borrow_mut() = Some(captured));
    }

    /// [`Session::active`] for a callback that holds no session: the same check
    /// of the session this write captured, for a unit that has begun nothing.
    fn captured_active(session: &RestartSession) -> Result<()> {
        CAPTURED.with(|slot| match slot.borrow().as_ref() {
            Some(captured) => check_active(
                &captured.state,
                &captured.caller,
                captured.head.clone(),
                &captured.lineage,
                None,
                session,
            ),
            None => Err(StoreError::StaleEpoch),
        })
    }

    /// Read only after the callback returned `Ok`, in the closure that armed it.
    pub(super) fn take_fence() -> Option<Fence> {
        FENCE.with(|slot| slot.borrow_mut().take())
    }

    pub(super) fn probe(session: &Session, point: PublishPoint) {
        if let Some(state) = &session.native {
            state.call(point);
        }
    }

    /// Take the publication lock and re-read the latch under it. The guard is
    /// held until the closure returns, so the rename and the activation both
    /// happen before a publisher can set the latch.
    pub(super) fn publication(fence: Option<&Fence>) -> Result<Option<MutexGuard<'_, ()>>> {
        let Some(fence) = fence else {
            return Ok(None);
        };
        let held = fence.publish.lock().unwrap_or_else(PoisonError::into_inner);
        if fence.latch.load(Ordering::Acquire) {
            fence.refused.store(true, Ordering::Release);
            return Err(StoreError::StaleEpoch);
        }
        Ok(Some(held))
    }

    /// After the rename returned `Ok`: the second probe, then the activation of
    /// the session this unit began. An error or an unwind never gets here.
    pub(super) fn published(session: &mut Session) {
        if !session.dirty {
            return;
        }
        let Some(state) = session.native.clone() else {
            return;
        };
        state.call(PublishPoint::Renamed);
        if let Some(issued) = session.issued.take() {
            let mut slot = state.slot.lock().unwrap_or_else(PoisonError::into_inner);
            slot.project = Some(session.caller.project.clone());
            slot.active = Some(issued);
        }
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

/// Tests of the native restart authority (E330 L1). Each names the first
/// assertion its negative control must reach. A write that the test lets fail
/// is always followed by a fresh read of the document, never by the instance
/// that wrote it.
#[cfg(test)]
mod native_restart_tests {
    use super::*;
    use crate::data_dir::{DataDir, DataDirError, Holder, LockKind};
    use orch_core::store::leases::restart::{ExecutionIdentity, RestartSession};
    use orch_core::store::{Principal, StorageExt};
    use serde_json::{Value, json};
    use sha2::{Digest, Sha256};
    use std::os::unix::fs::MetadataExt;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::sync::mpsc;
    use std::time::Duration;

    /// The bytes the unmodified serializer wrote for one claim at `now_ms` 0, captured
    /// at the base commit `c3f72742` before any of this module existed.
    const PLAIN_CLAIM: &str = r##"{
  "finish_usage": {},
  "finish_results": {},
  "finish_totals": {
    "runs": 0,
    "tasks_completed": 0,
    "tasks_failed": 0,
    "runtime_ms": 0,
    "tokens_input": null,
    "tokens_output": null,
    "tokens_reasoning": null,
    "tokens_cache_read": null,
    "tokens_cache_write": null
  },
  "attention": {
    "issued": 0,
    "rows": {}
  },
  "counters": {},
  "records": [],
  "events": {
    "rows": {},
    "gaps": {}
  },
  "intents": {
    "rows": {},
    "last": 0
  },
  "leases": {
    "leases": {
      "t": {
        "agent": "a",
        "run": "r",
        "lineage": "file-lineage-1",
        "epoch": 1,
        "expires_at": 120000
      }
    },
    "epochs": {
      "t": 1
    }
  },
  "allocations": {
    "watermarks": {},
    "bindings": {}
  },
  "request_keys": {
    "rows": []
  },
  "retries": {
    "rows": {}
  }
}"##;
    const PLAIN_CLAIM_SHA256: &str =
        "28685679e46f774d14bac7f293cdd47bb17626cc68dc7f64a6caea8fcfa961ff";

    fn owner() -> Caller {
        caller_of(
            "p",
            Principal::Owner {
                identity: "synthetic".into(),
            },
        )
    }

    fn caller_of(project: &str, principal: Principal) -> Caller {
        Caller {
            project: project.into(),
            principal,
        }
    }

    fn holder() -> Holder {
        Holder {
            kind: LockKind::Daemon,
            pid: std::process::id(),
            started_at: "synthetic".into(),
            binary_version: "native-restart-test".into(),
            executable: "native-restart-test".into(),
        }
    }

    /// The directory the lock is taken on: a subdirectory, which the lock creates
    /// private whatever the umask, as the temporary directory itself is not.
    fn lock_path(dir: &Path) -> PathBuf {
        dir.join("data")
    }

    fn acquire(dir: &Path) -> Arc<DataDir> {
        Arc::new(DataDir::acquire_with_probe(&lock_path(dir), &holder(), |_| Ok(true)).unwrap())
    }

    fn root_of(data: &DataDir) -> PathBuf {
        data.database_path().with_file_name("file-native")
    }

    fn document_path(root: &Path) -> PathBuf {
        root.join("p-70").join(DOCUMENT)
    }

    /// SHA-256 and inode of the document, or `None` while there is none. A rename
    /// always yields a new inode, so an equal pair means no persist ran.
    #[derive(Debug, PartialEq, Eq)]
    struct Snap(Option<(String, u64)>);

    fn snap(root: &Path) -> Snap {
        let path = document_path(root);
        match std::fs::read(&path) {
            Ok(bytes) => Snap(Some((
                format!("{:x}", Sha256::digest(&bytes)),
                std::fs::metadata(&path).unwrap().ino(),
            ))),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Snap(None),
            Err(e) => panic!("cannot read the document: {e}"),
        }
    }

    fn raw(root: &Path) -> Value {
        serde_json::from_slice(&std::fs::read(document_path(root)).unwrap()).unwrap()
    }

    /// An in-place edit: the inode stays, as a hand edit would leave it.
    fn edit(root: &Path, change: impl FnOnce(&mut Value)) {
        let mut value = raw(root);
        change(&mut value);
        std::fs::write(
            document_path(root),
            serde_json::to_vec_pretty(&value).unwrap(),
        )
        .unwrap();
    }

    fn fresh(root: &Path) -> FileStorage {
        FileStorage::new(root)
    }

    fn run_of(id: &str, task: &str, agent: &str) -> orch_domain::Run {
        serde_json::from_value(json!({"id":id,"task_id":task,"agent_id":agent,"attempt":10,"status":"running","started_at":"opaque","workspace_path":"synthetic","prompt":""})).unwrap()
    }

    fn own() -> ExecutionIdentity {
        crate::clock::observe_local_process(std::process::id()).unwrap()
    }

    /// Another live process, so the evidence differs and still verifies.
    fn parent() -> ExecutionIdentity {
        crate::clock::observe_local_process(std::os::unix::process::parent_id()).unwrap()
    }

    fn peer() -> ExecutionIdentity {
        ExecutionIdentity::Peer {
            alias: "alias".into(),
            execution_key: "key".into(),
            session: "session".into(),
        }
    }

    fn peer_v2() -> ExecutionIdentity {
        ExecutionIdentity::PeerV2 {
            controller_id: "controller".into(),
            alias: "alias".into(),
            execution_key: "key".into(),
            worker_task_id: "worker".into(),
            session: format!("worker:{}", "n".repeat(32)),
        }
    }

    async fn begin(storage: &FileStorage) -> Result<RestartSession> {
        storage
            .transaction(owner(), Lane::Entities, |u| u.begin_restart_session())
            .await
    }

    /// Claim `task` for `agent` with a Run row, and bind `evidence` beside them in
    /// the same write.
    async fn bind(
        storage: &FileStorage,
        session: &RestartSession,
        task: &str,
        evidence: ExecutionIdentity,
    ) -> Lease {
        let session = session.clone();
        let (task, agent, run) = (task.to_owned(), format!("a-{task}"), format!("r-{task}"));
        storage
            .transaction(owner(), Lane::Claims, move |u| {
                let ClaimedRunOutcome::Granted { lease, .. } =
                    u.allocate_claimed_run(run_of(&run, &task, &agent), 0)?
                else {
                    panic!("held")
                };
                u.reserve_restart_binding(&session, &lease, &evidence)?;
                Ok(lease)
            })
            .await
            .unwrap()
    }

    /// The outcome of calling `operation` in a write that catches its error and
    /// commits whatever else it did. Refusals must leave no trace.
    async fn caught<T: Send + 'static>(
        storage: &FileStorage,
        operation: impl FnOnce(&mut dyn UnitOfWork) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        storage
            .transaction(owner(), Lane::Entities, move |u| Ok(operation(u)))
            .await
            .unwrap_or_else(|e| panic!("the catching write failed: {e:?}"))
    }

    /// Two published sessions and one binding on a fresh data directory. Returns
    /// the document root; every handle is dropped, so the lock is free again.
    async fn two_sessions_one_binding(path: &Path) -> PathBuf {
        let root;
        {
            let data = acquire(path);
            root = root_of(&data);
            let storage = FileStorage::native(&data).unwrap();
            let first = begin(&storage).await.unwrap();
            bind(&storage, &first, "t", own()).await;
        }
        let data = acquire(path);
        let storage = FileStorage::native(&data).unwrap();
        begin(&storage).await.unwrap();
        root
    }

    // IV-1
    #[tokio::test]
    async fn fresh_native_session_is_sequence_one_and_refuses_a_second_begin() {
        let dir = tempfile::tempdir().unwrap();
        let data = acquire(dir.path());
        let root = root_of(&data);
        let storage = FileStorage::native(&data).unwrap();
        let session = begin(&storage).await.unwrap();
        assert_eq!(session.sequence, 1);
        assert_eq!(session.previous, None);
        assert_eq!(session.lineage, FIRST_LINEAGE);
        assert_eq!(session.identity.len(), 32);
        // A fresh instance reads what the writer published.
        let read = fresh(&root).restart_readback(owner()).await.unwrap();
        assert_eq!(read.head, Some(1));
        assert_eq!(read.history.len(), 1);
        assert_eq!(read.history[0].session(), session);
        assert_eq!(raw(&root)["restart"]["head"], json!(1));
        assert!(!data.database_path().exists());
        // The second begin on the same lock refuses and changes nothing.
        let before = snap(&root);
        assert!(matches!(begin(&storage).await, Err(StoreError::StaleEpoch)));
        assert_eq!(snap(&root), before);
        // So does a new instance on the same lock: the lock was burned.
        drop(storage);
        let again = FileStorage::native(&data).unwrap();
        assert!(matches!(begin(&again).await, Err(StoreError::StaleEpoch)));
        assert_eq!(snap(&root), before);
    }

    // IV-2
    #[tokio::test]
    async fn native_session_after_reacquire_follows_the_prior() {
        let dir = tempfile::tempdir().unwrap();
        let first = {
            let data = acquire(dir.path());
            let storage = FileStorage::native(&data).unwrap();
            begin(&storage).await.unwrap()
        };
        assert!(
            DataDir::acquire_with_probe(&lock_path(dir.path()), &holder(), |_| Ok(true)).is_ok()
        );
        let data = acquire(dir.path());
        let root = root_of(&data);
        let storage = FileStorage::native(&data).unwrap();
        let second = begin(&storage).await.unwrap();
        assert_eq!(second.sequence, first.sequence + 1);
        assert_eq!(second.previous, Some(first.sequence));
        assert_ne!(second.identity, first.identity);
        assert_eq!(second.lineage, first.lineage);
        let read = fresh(&root).restart_readback(owner()).await.unwrap();
        assert_eq!(read.head, Some(2));
        let history: Vec<_> = read.history.iter().map(DiskSession::session).collect();
        assert_eq!(history, vec![first, second]);
    }

    // IV-3
    #[tokio::test]
    async fn plain_file_storage_keeps_restart_refusals_and_bytes() {
        let dir = tempfile::tempdir().unwrap();
        let plain = FileStorage::new(dir.path());
        let session = RestartSession {
            sequence: 1,
            identity: "0".repeat(32),
            lineage: FIRST_LINEAGE.into(),
            previous: None,
        };
        let lease = Lease {
            task: "t".into(),
            agent: "a".into(),
            run: "r".into(),
            lineage: FIRST_LINEAGE.into(),
            epoch: 1,
            expires_at: 0,
        };
        let refused = caught(&plain, move |u| {
            Ok([
                u.begin_restart_session().err(),
                u.get_restart_session().err(),
                u.get_restart_binding("t").err(),
                u.reserve_restart_binding(&session, &lease, &own()).err(),
                u.renew_restart_binding(&session, &lease, &own(), 0).err(),
                u.reattach_restart_binding(&session, &session, &lease, &own(), 0)
                    .err(),
            ])
        })
        .await
        .unwrap();
        assert!(
            refused
                .iter()
                .all(|e| matches!(e, Some(StoreError::StaleEpoch))),
            "{refused:?}"
        );
        assert_eq!(snap(dir.path()), Snap(None));
        let elapsed = plain
            .restart_elapsed(
                owner(),
                &RestartSession {
                    sequence: 1,
                    identity: "0".repeat(32),
                    lineage: FIRST_LINEAGE.into(),
                    previous: None,
                },
            )
            .await;
        assert!(matches!(elapsed, Err(StoreError::StaleEpoch)));
        // A plain write is byte for byte what the unmodified serializer wrote.
        let claim = |u: &mut dyn UnitOfWork| {
            u.claim_lease(
                &NewLease {
                    task: "t".into(),
                    agent: "a".into(),
                    run: "r".into(),
                },
                0,
            )
            .map(|_| ())
        };
        plain
            .transaction(owner(), Lane::Claims, claim)
            .await
            .unwrap();
        let bytes = std::fs::read(document_path(dir.path())).unwrap();
        assert_eq!(format!("{:x}", Sha256::digest(&bytes)), PLAIN_CLAIM_SHA256);
        assert_eq!(String::from_utf8(bytes).unwrap(), PLAIN_CLAIM);
        // A native instance that publishes no restart state writes the same bytes.
        let native_dir = tempfile::tempdir().unwrap();
        let data = acquire(native_dir.path());
        let native = FileStorage::native(&data).unwrap();
        native
            .transaction(owner(), Lane::Claims, claim)
            .await
            .unwrap();
        assert_eq!(
            std::fs::read_to_string(document_path(&root_of(&data))).unwrap(),
            PLAIN_CLAIM
        );
        // And it still refuses what the file reference never supported.
        let still = caught(&native, |u| {
            let session = u.get_restart_session();
            assert!(matches!(session, Ok(None)));
            let lease = u.get_lease("t")?.unwrap();
            let current = RestartSession {
                sequence: 1,
                identity: "0".repeat(32),
                lineage: FIRST_LINEAGE.into(),
                previous: None,
            };
            Ok(
                u.reattach_restart_binding(&current, &current, &lease, &own(), 0)
                    .err(),
            )
        })
        .await
        .unwrap();
        assert!(matches!(still, Some(StoreError::StaleEpoch)));
    }

    // IV-4
    #[tokio::test]
    async fn native_elapsed_requires_active_and_persisted_head() {
        #[derive(Debug)]
        struct Scripted;
        impl crate::clock::ElapsedSource for Scripted {
            fn read(&mut self, session: &str) -> std::io::Result<orch_core::clock::ElapsedSample> {
                Ok(orch_core::clock::ElapsedSample {
                    origin: orch_core::clock::ElapsedOrigin {
                        boot_id: "boot".into(),
                        session: session.into(),
                    },
                    millis: 1,
                })
            }
        }
        let dir = tempfile::tempdir().unwrap();
        let data = acquire(dir.path());
        let root = root_of(&data);
        let storage = FileStorage::native(&data).unwrap();
        let session = begin(&storage).await.unwrap();
        let before = snap(&root);
        // The session this instance published and holds yields one.
        storage.restart_elapsed(owner(), &session).await.unwrap();
        storage
            .restart_elapsed_with_source(owner(), &session, Box::new(Scripted))
            .await
            .unwrap();
        assert_eq!(snap(&root), before, "an elapsed observation writes nothing");
        // A session this instance never issued is refused, whatever it names.
        let mut unissued = session.clone();
        unissued.identity = "f".repeat(32);
        assert!(matches!(
            storage.restart_elapsed(owner(), &unissued).await,
            Err(StoreError::StaleEpoch)
        ));
        // A plain instance on the same root holds no session.
        assert!(matches!(
            fresh(&root).restart_elapsed(owner(), &session).await,
            Err(StoreError::StaleEpoch)
        ));
        // Not the Owner, and not the project the instance is bound to.
        for who in [
            caller_of(
                "p",
                Principal::Worker {
                    identity: "synthetic".into(),
                },
            ),
            caller_of(
                "other",
                Principal::Owner {
                    identity: "synthetic".into(),
                },
            ),
        ] {
            assert!(matches!(
                storage.restart_elapsed(who, &session).await,
                Err(StoreError::StaleEpoch)
            ));
        }
        // The persisted head is read afresh: an edited head refuses, restored it
        // answers again.
        let original = std::fs::read(document_path(&root)).unwrap();
        edit(&root, |v| {
            v["restart"]["history"][0]["identity"] = json!("e".repeat(32));
        });
        let edited = snap(&root);
        assert!(matches!(
            storage.restart_elapsed(owner(), &session).await,
            Err(StoreError::StaleEpoch)
        ));
        assert_eq!(snap(&root), edited);
        std::fs::write(document_path(&root), original).unwrap();
        storage.restart_elapsed(owner(), &session).await.unwrap();
    }

    // §2.4: both elapsed APIs are the read-only Entities write. Each settles as a
    // write does: one AfterWork cut, the commit fence taken after the callback,
    // no document written and no Renamed cut. A refusal fails the callback before
    // any cut.
    #[tokio::test]
    async fn native_elapsed_settles_as_a_read_only_write() {
        #[derive(Debug)]
        struct Arming {
            publish: Arc<Mutex<()>>,
            latch: Arc<AtomicBool>,
            refused: Arc<AtomicBool>,
        }
        impl crate::clock::ElapsedSource for Arming {
            fn read(&mut self, session: &str) -> std::io::Result<orch_core::clock::ElapsedSample> {
                // On the write's thread, inside its callback, as the engine arms it.
                FileStorage::arm_commit_fence(
                    self.publish.clone(),
                    self.latch.clone(),
                    self.refused.clone(),
                );
                Ok(orch_core::clock::ElapsedSample {
                    origin: orch_core::clock::ElapsedOrigin {
                        boot_id: "boot".into(),
                        session: session.into(),
                    },
                    millis: 1,
                })
            }
        }
        let dir = tempfile::tempdir().unwrap();
        let data = acquire(dir.path());
        let root = root_of(&data);
        let watching = Arc::new(AtomicBool::new(false));
        let after_work = Arc::new(AtomicUsize::new(0));
        let renamed = Arc::new(AtomicUsize::new(0));
        let storage = FileStorage::native_with_probe(&data, {
            let (watching, after_work, renamed) =
                (watching.clone(), after_work.clone(), renamed.clone());
            move |point| {
                if watching.load(Ordering::Acquire) {
                    match point {
                        PublishPoint::AfterWork => after_work.fetch_add(1, Ordering::AcqRel),
                        PublishPoint::Renamed => renamed.fetch_add(1, Ordering::AcqRel),
                    };
                }
            }
        })
        .unwrap();
        let session = begin(&storage).await.unwrap();
        let before = snap(&root);
        watching.store(true, Ordering::Release);

        storage.restart_elapsed(owner(), &session).await.unwrap();
        assert_eq!(
            after_work.swap(0, Ordering::AcqRel),
            1,
            "restart_elapsed: one AfterWork cut"
        );
        let (publish, latch, refused) = (
            Arc::new(Mutex::new(())),
            Arc::new(AtomicBool::new(false)),
            Arc::new(AtomicBool::new(false)),
        );
        storage
            .restart_elapsed_with_source(
                owner(),
                &session,
                Box::new(Arming {
                    publish: publish.clone(),
                    latch: latch.clone(),
                    refused: refused.clone(),
                }),
            )
            .await
            .unwrap();
        assert_eq!(
            after_work.swap(0, Ordering::AcqRel),
            1,
            "restart_elapsed_with_source: one AfterWork cut"
        );
        assert!(!refused.load(Ordering::Acquire));
        assert!(
            publish.try_lock().is_ok(),
            "the publication lock is released when the write leaves"
        );

        // An armed fence is taken after the callback, as for any write: a latch
        // published meanwhile refuses the observation and nothing is minted.
        latch.store(true, Ordering::Release);
        let fenced = storage
            .restart_elapsed_with_source(
                owner(),
                &session,
                Box::new(Arming {
                    publish: publish.clone(),
                    latch: latch.clone(),
                    refused: refused.clone(),
                }),
            )
            .await;
        assert!(matches!(fenced, Err(StoreError::StaleEpoch)), "{fenced:?}");
        assert!(refused.load(Ordering::Acquire), "the fence refused it");
        assert_eq!(
            after_work.swap(0, Ordering::AcqRel),
            1,
            "the fenced write still reached its AfterWork cut"
        );
        assert!(publish.try_lock().is_ok());

        // A refusal fails the callback, which never reaches a cut.
        let mut unissued = session.clone();
        unissued.identity = "f".repeat(32);
        assert!(matches!(
            storage.restart_elapsed(owner(), &unissued).await,
            Err(StoreError::StaleEpoch)
        ));
        assert_eq!(after_work.load(Ordering::Acquire), 0);

        assert_eq!(renamed.load(Ordering::Acquire), 0, "nothing was renamed");
        assert_eq!(snap(&root), before, "no persistence");
        // The slot an armed callback left is not read by the next write.
        watching.store(false, Ordering::Release);
        storage.restart_elapsed(owner(), &session).await.unwrap();
    }

    // §2.3 and §6.5: both getters answer only the project the instance is bound to.
    #[tokio::test]
    async fn native_getters_refuse_a_project_the_instance_is_not_bound_to() {
        let other = || {
            caller_of(
                "other",
                Principal::Owner {
                    identity: "synthetic".into(),
                },
            )
        };
        // Before any session the instance is bound to nothing and answers every
        // Owner, as the unbound fixture of the plain-bytes test does.
        let unbound_dir = tempfile::tempdir().unwrap();
        let unbound_data = acquire(unbound_dir.path());
        let unbound = FileStorage::native(&unbound_data).unwrap();
        let empty = unbound
            .transaction(other(), Lane::Entities, |u| {
                Ok((u.get_restart_session()?, u.get_restart_binding("t")?))
            })
            .await
            .unwrap();
        assert_eq!(empty, (None, None));

        let dir = tempfile::tempdir().unwrap();
        let data = acquire(dir.path());
        let root = root_of(&data);
        let storage = FileStorage::native(&data).unwrap();
        let session = begin(&storage).await.unwrap();
        let lease = bind(&storage, &session, "t", own()).await;
        let bound = snap(&root);
        // The bound project reads what was published.
        let same = caught(&storage, |u| {
            Ok((u.get_restart_session()?, u.get_restart_binding("t")?))
        })
        .await
        .unwrap();
        assert_eq!(same.0, Some(session.clone()));
        assert_eq!(same.1.map(|binding| binding.lease), Some(lease));
        // Another project's Owner is refused by each getter, not answered empty.
        let refused = storage
            .transaction(other(), Lane::Entities, |u| {
                Ok((
                    u.get_restart_session().err(),
                    u.get_restart_binding("t").err(),
                ))
            })
            .await
            .unwrap();
        assert!(
            matches!(refused.0, Some(StoreError::StaleEpoch)),
            "the session getter: {:?}",
            refused.0
        );
        assert!(
            matches!(refused.1, Some(StoreError::StaleEpoch)),
            "the binding getter: {:?}",
            refused.1
        );
        assert_eq!(snap(&root), bound);
    }

    // IV-5's atomicity vector. The erratum (§4.5) keeps it apart from the split
    // schedule below: a callback error before any write leaves both sides absent
    // whether the binding shares the row's write or not, so it is no falsifier of
    // a binding written in a second write.
    #[tokio::test]
    async fn native_binding_callback_abort_publishes_neither_row_nor_binding() {
        let dir = tempfile::tempdir().unwrap();
        let data = acquire(dir.path());
        let root = root_of(&data);
        let storage = FileStorage::native(&data).unwrap();
        let session = begin(&storage).await.unwrap();
        let before = snap(&root);
        let failed: Result<()> = {
            let session = session.clone();
            storage
                .transaction(owner(), Lane::Claims, move |u| {
                    let ClaimedRunOutcome::Granted { lease, .. } =
                        u.allocate_claimed_run(run_of("r-lost", "lost", "a-lost"), 0)?
                    else {
                        panic!("held")
                    };
                    u.reserve_restart_binding(&session, &lease, &own())?;
                    Err(StoreError::Backend(Error::other("callback error")))
                })
                .await
        };
        assert!(matches!(failed, Err(StoreError::Backend(_))));
        assert_eq!(snap(&root), before);
        let read = fresh(&root);
        assert!(
            read.restart_readback(owner())
                .await
                .unwrap()
                .bindings
                .is_empty()
        );
        let snapshot = read.read(owner()).await.unwrap();
        assert!(
            snapshot
                .get(EntityKind::Run, "r-lost")
                .await
                .unwrap()
                .is_none()
        );
    }

    // IV-5, the failed publication. The probe of the first AfterWork cut after it
    // is armed takes the document away and leaves a directory in its place, so the
    // rename that follows that cut cannot happen. A unit that published any part
    // of itself earlier, inside its own callback, leaves that part behind; a unit
    // that publishes once leaves nothing. This does not witness a split into two
    // write units, whose first write would meet the fault before its own rename:
    // `native_binding_publishes_with_its_running_row` does. The document is put
    // back and read by a fresh instance, never by the writer.
    #[tokio::test]
    async fn native_binding_failed_publication_leaves_no_part() {
        let dir = tempfile::tempdir().unwrap();
        let data = acquire(dir.path());
        let root = root_of(&data);
        let armed = Arc::new(AtomicBool::new(false));
        let aside = root.join("p-70").join("state.aside");
        let storage = FileStorage::native_with_probe(&data, {
            let (armed, document, aside) = (armed.clone(), document_path(&root), aside.clone());
            move |point| {
                if point == PublishPoint::AfterWork && armed.swap(false, Ordering::AcqRel) {
                    std::fs::rename(&document, &aside).unwrap();
                    std::fs::create_dir(&document).unwrap();
                }
            }
        })
        .unwrap();
        let session = begin(&storage).await.unwrap();
        let before = snap(&root);

        armed.store(true, Ordering::Release);
        let failed: Result<()> = {
            let session = session.clone();
            storage
                .transaction(owner(), Lane::Claims, move |u| {
                    let ClaimedRunOutcome::Granted { lease, .. } =
                        u.allocate_claimed_run(run_of("r-t", "t", "a-t"), 0)?
                    else {
                        panic!("held")
                    };
                    u.reserve_restart_binding(&session, &lease, &own())
                })
                .await
        };
        assert!(matches!(failed, Err(StoreError::Backend(_))), "{failed:?}");
        assert!(!armed.load(Ordering::Acquire), "the probe took its cut");
        std::fs::remove_dir(document_path(&root)).unwrap();
        std::fs::rename(&aside, document_path(&root)).unwrap();
        let read = fresh(&root);
        let snapshot = read.read(owner()).await.unwrap();
        let row = snapshot
            .get(EntityKind::Run, "r-t")
            .await
            .unwrap()
            .is_some();
        let leased = snapshot.read_lease("t").await.unwrap().is_some();
        let bound = !read
            .restart_readback(owner())
            .await
            .unwrap()
            .bindings
            .is_empty();
        assert_eq!(
            (row, leased, bound),
            (false, false, false),
            "the row, the lease and the binding publish together or not at all"
        );
        assert_eq!(snap(&root), before);
    }

    // IV-5, the schedule of erratum §4.5 (N-BIND). One write unit claims the task,
    // writes its Running row and binds it. The probe of the first AfterWork cut
    // after `watching` only arms a flag, and the rename is allowed. A binding
    // written by a second write unit has its own closure consume that flag and
    // fail, after the first unit published the row and the lease: the fresh
    // readback is then split, and it is the first thing asserted, before the
    // outcome of the unit is looked at. The document is read by a fresh
    // instance, never by the writer.
    #[tokio::test]
    async fn native_binding_publishes_with_its_running_row() {
        let dir = tempfile::tempdir().unwrap();
        let data = acquire(dir.path());
        let root = root_of(&data);
        let watching = Arc::new(AtomicBool::new(false));
        let armed = Arc::new(AtomicBool::new(false));
        let cuts = Arc::new(AtomicUsize::new(0));
        let storage = FileStorage::native_with_probe(&data, {
            let (watching, armed, cuts) = (watching.clone(), armed.clone(), cuts.clone());
            move |point| {
                if point == PublishPoint::AfterWork && watching.load(Ordering::Acquire) {
                    cuts.fetch_add(1, Ordering::AcqRel);
                    armed.store(true, Ordering::Release);
                }
            }
        })
        .unwrap();
        let session = begin(&storage).await.unwrap();
        let before = snap(&root);

        watching.store(true, Ordering::Release);
        let outcome: Result<Lease> = {
            let session = session.clone();
            storage
                .transaction(owner(), Lane::Claims, move |u| {
                    let ClaimedRunOutcome::Granted { lease, .. } =
                        u.allocate_claimed_run(run_of("r-t", "t", "a-t"), 0)?
                    else {
                        panic!("held")
                    };
                    u.reserve_restart_binding(&session, &lease, &own())?;
                    Ok(lease)
                })
                .await
        };
        watching.store(false, Ordering::Release);
        let read = fresh(&root);
        let snapshot = read.read(owner()).await.unwrap();
        let row = snapshot
            .get(EntityKind::Run, "r-t")
            .await
            .unwrap()
            .is_some();
        let leased = snapshot.read_lease("t").await.unwrap().is_some();
        let state = read.restart_readback(owner()).await.unwrap();
        assert_eq!(
            (row, leased, !state.bindings.is_empty()),
            (true, true, true),
            "the row, the lease and the binding publish together or not at all"
        );
        let lease = outcome.unwrap();
        assert_eq!(
            cuts.load(Ordering::Acquire),
            1,
            "one unit, one AfterWork cut"
        );
        assert!(
            armed.load(Ordering::Acquire),
            "the cut armed the flag and no second closure took it"
        );
        let after = snap(&root);
        assert_ne!(after, before);
        assert_eq!(state.bindings.len(), 1);
        let stored = state.bindings["t"].binding();
        assert_eq!(stored.lease, lease);
        assert_eq!(stored.session, session.sequence);
        assert_eq!(stored.evidence, own());
        assert_eq!(snapshot.read_lease("t").await.unwrap(), Some(lease.clone()));

        // An identical retry alone is inert: no persist, so the inode is unchanged.
        let retry = {
            let (session, lease) = (session.clone(), lease.clone());
            caught(&storage, move |u| {
                u.reserve_restart_binding(&session, &lease, &own())
            })
            .await
        };
        assert!(retry.is_ok());
        assert_eq!(snap(&root), after);

        // Different evidence for the same lease, a stale lease, a session that is
        // not active, a worker and both peer forms are refused without a trace.
        let mut aged = lease.clone();
        aged.expires_at += 1;
        let mut unissued = session.clone();
        unissued.identity = "f".repeat(32);
        for (label, evidence, lease, session) in [
            ("other process", parent(), lease.clone(), session.clone()),
            ("peer", peer(), lease.clone(), session.clone()),
            ("peer v2", peer_v2(), lease.clone(), session.clone()),
            ("stale lease", own(), aged, session.clone()),
            ("unissued session", own(), lease.clone(), unissued),
        ] {
            let refused = caught(&storage, move |u| {
                u.reserve_restart_binding(&session, &lease, &evidence)
            })
            .await;
            assert!(matches!(refused, Err(StoreError::StaleEpoch)), "{label}");
            assert_eq!(snap(&root), after, "{label}");
        }
        let worker = {
            let (session, lease) = (session.clone(), lease.clone());
            storage
                .transaction(
                    caller_of(
                        "p",
                        Principal::Worker {
                            identity: "synthetic".into(),
                        },
                    ),
                    Lane::Entities,
                    move |u| Ok(u.reserve_restart_binding(&session, &lease, &own())),
                )
                .await
                .unwrap()
        };
        assert!(matches!(worker, Err(StoreError::StaleEpoch)));
        assert_eq!(snap(&root), after);
        // Only the Owner reads the restart state through the port.
        for who in [
            caller_of(
                "p",
                Principal::Worker {
                    identity: "synthetic".into(),
                },
            ),
            caller_of(
                "p",
                Principal::Task {
                    identity: "synthetic".into(),
                    task: "t".into(),
                    run: "r-t".into(),
                    lineage: FIRST_LINEAGE.into(),
                    epoch: 1,
                },
            ),
        ] {
            let seen = storage
                .transaction(who, Lane::Entities, |u| {
                    Ok((
                        u.get_restart_session().err(),
                        u.get_restart_binding("t").err(),
                    ))
                })
                .await
                .unwrap();
            assert!(matches!(seen.0, Some(StoreError::StaleEpoch)));
            assert!(matches!(seen.1, Some(StoreError::StaleEpoch)));
        }
        // The binding the writer stored is the one a read through the port returns.
        let through = caught(&storage, |u| u.get_restart_binding("t"))
            .await
            .unwrap();
        assert_eq!(through, Some(stored));
    }

    // IV-6
    #[tokio::test]
    async fn native_renew_moves_lease_and_binding_together() {
        let dir = tempfile::tempdir().unwrap();
        let data = acquire(dir.path());
        let root = root_of(&data);
        let storage = FileStorage::native(&data).unwrap();
        let session = begin(&storage).await.unwrap();
        let lease = bind(&storage, &session, "t", own()).await;
        let before = snap(&root);

        // Refusals first: each leaves the document exactly as it was.
        let mut aged = lease.clone();
        aged.expires_at += 1;
        for (label, evidence, lease, now) in [
            ("other process", parent(), lease.clone(), 5_000),
            ("peer", peer(), lease.clone(), 5_000),
            ("peer v2", peer_v2(), lease.clone(), 5_000),
            ("stale lease", own(), aged, 5_000),
        ] {
            let session = session.clone();
            let refused = caught(&storage, move |u| {
                u.renew_restart_binding(&session, &lease, &evidence, now)
            })
            .await;
            assert!(matches!(refused, Err(StoreError::StaleEpoch)), "{label}");
            assert_eq!(snap(&root), before, "{label}");
        }
        let overflow = {
            let (session, lease) = (session.clone(), lease.clone());
            caught(&storage, move |u| {
                u.renew_restart_binding(&session, &lease, &own(), i64::MAX)
            })
            .await
        };
        assert!(matches!(overflow, Err(StoreError::CounterExhausted)));
        assert_eq!(snap(&root), before);
        // A lease without a binding has nothing to renew.
        let bare = {
            let session = session.clone();
            storage
                .transaction(owner(), Lane::Claims, move |u| {
                    let ClaimOutcome::Granted(lease) = u.claim_lease(
                        &NewLease {
                            task: "bare".into(),
                            agent: "a-bare".into(),
                            run: "r-bare".into(),
                        },
                        0,
                    )?
                    else {
                        panic!("held")
                    };
                    Ok((
                        lease.clone(),
                        u.renew_restart_binding(&session, &lease, &own(), 5_000),
                    ))
                })
                .await
                .unwrap()
        };
        assert!(matches!(bare.1, Err(StoreError::StaleEpoch)));
        let claimed = snap(&root);

        // The renewal moves the lease and its binding in one persist.
        let renewed = {
            let (session, lease) = (session.clone(), lease.clone());
            storage
                .transaction(owner(), Lane::Claims, move |u| {
                    u.renew_restart_binding(&session, &lease, &own(), 5_000)
                })
                .await
                .unwrap()
        };
        assert_eq!(
            renewed.expires_at,
            5_000 + orch_core::store::leases::LEASE_MS
        );
        assert_ne!(snap(&root), claimed);
        let read = fresh(&root);
        let state = read.restart_readback(owner()).await.unwrap();
        assert_eq!(state.bindings["t"].lease.lease(), renewed);
        let snapshot = read.read(owner()).await.unwrap();
        assert_eq!(
            snapshot.read_lease("t").await.unwrap(),
            Some(renewed.clone())
        );
        // The old lease value no longer matches: renewing twice with it is stale.
        let again = {
            let session = session.clone();
            caught(&storage, move |u| {
                u.renew_restart_binding(&session, &lease, &own(), 9_000)
            })
            .await
        };
        assert!(matches!(again, Err(StoreError::StaleEpoch)));

        // A binding of an earlier incarnation is not renewed by a later one: there
        // is no reattach on the file reference.
        drop(storage);
        drop(data);
        let data = acquire(dir.path());
        let storage = FileStorage::native(&data).unwrap();
        let published = snap(&root);
        let second = begin(&storage).await.unwrap();
        assert_ne!(snap(&root), published, "the begin itself published");
        let held = snap(&root);
        let (renew, reserve) = {
            let (second, renewed) = (second.clone(), renewed.clone());
            caught(&storage, move |u| {
                Ok((
                    u.renew_restart_binding(&second, &renewed, &own(), 9_000)
                        .err(),
                    u.reserve_restart_binding(&second, &renewed, &own()).err(),
                ))
            })
            .await
            .unwrap()
        };
        assert!(matches!(renew, Some(StoreError::StaleEpoch)));
        assert!(matches!(reserve, Some(StoreError::StaleEpoch)));
        assert_eq!(snap(&root), held);
    }

    // §1.6
    #[tokio::test]
    async fn native_restart_disk_types_round_trip_exactly() {
        let dir = tempfile::tempdir().unwrap();
        let root = two_sessions_one_binding(dir.path()).await;
        let bytes = std::fs::read(document_path(&root)).unwrap();
        let state = fresh(&root).restart_readback(owner()).await.unwrap();
        assert_eq!(state.history.len(), 2);
        assert_eq!(state.bindings.len(), 1);
        assert_eq!(state.head, Some(2));
        // Load and persist reproduce the document byte for byte.
        let project_dir = root.join("p-70");
        let loaded = load(&project_dir, "p").unwrap();
        persist(&project_dir, &loaded).unwrap();
        assert_eq!(std::fs::read(document_path(&root)).unwrap(), bytes);
        // A plain write of something else keeps the restart state verbatim.
        let before = raw(&root)["restart"].clone();
        fresh(&root)
            .transaction(owner(), Lane::Claims, |u| {
                u.claim_lease(
                    &NewLease {
                        task: "other".into(),
                        agent: "a-other".into(),
                        run: "r-other".into(),
                    },
                    0,
                )
                .map(|_| ())
            })
            .await
            .unwrap();
        assert_eq!(raw(&root)["restart"], before);
        assert_ne!(std::fs::read(document_path(&root)).unwrap(), bytes);
    }

    // §1.6
    #[tokio::test]
    async fn native_restart_corrupt_documents_fail_closed() {
        let dir = tempfile::tempdir().unwrap();
        let root = two_sessions_one_binding(dir.path()).await;
        let good = std::fs::read(document_path(&root)).unwrap();
        type Damage = fn(&mut Value);
        let damages: [(&str, Damage); 16] = [
            ("head is not the last session", |v| {
                v["restart"]["head"] = json!(1)
            }),
            ("sequence gap", |v| {
                v["restart"]["history"][1]["sequence"] = json!(3);
                v["restart"]["head"] = json!(3);
            }),
            ("wrong previous", |v| {
                v["restart"]["history"][1]["previous"] = json!(null)
            }),
            ("first session has a previous", |v| {
                v["restart"]["history"][0]["previous"] = json!(0)
            }),
            ("duplicate identity", |v| {
                let first = v["restart"]["history"][0]["identity"].clone();
                v["restart"]["history"][1]["identity"] = first;
            }),
            ("identity is not hex", |v| {
                v["restart"]["history"][0]["identity"] = json!("g".repeat(32))
            }),
            ("identity is upper case", |v| {
                v["restart"]["history"][0]["identity"] = json!("A".repeat(32))
            }),
            ("identity has the wrong length", |v| {
                v["restart"]["history"][0]["identity"] = json!("a".repeat(31))
            }),
            ("empty lineage", |v| {
                v["restart"]["history"][0]["lineage"] = json!("")
            }),
            ("binding session past the head", |v| {
                v["restart"]["bindings"]["t"]["session"] = json!(3)
            }),
            ("binding key differs from its task", |v| {
                let binding = v["restart"]["bindings"]["t"].clone();
                v["restart"]["bindings"] = json!({"x": binding});
            }),
            ("peer evidence", |v| {
                v["restart"]["bindings"]["t"]["evidence"] = serde_json::to_value(peer()).unwrap();
            }),
            ("peer v2 evidence", |v| {
                v["restart"]["bindings"]["t"]["evidence"] =
                    serde_json::to_value(peer_v2()).unwrap();
            }),
            ("unknown field", |v| {
                v["restart"]["history"][0]["extra"] = json!(true)
            }),
            ("history is missing", |v| {
                v["restart"].as_object_mut().unwrap().remove("history");
            }),
            ("bindings are missing", |v| {
                v["restart"].as_object_mut().unwrap().remove("bindings");
            }),
        ];
        for (label, damage) in damages {
            std::fs::write(document_path(&root), &good).unwrap();
            edit(&root, damage);
            let broken = snap(&root);
            let storage = fresh(&root);
            assert!(
                matches!(storage.read(owner()).await, Err(StoreError::Backend(_))),
                "{label}: read"
            );
            assert!(
                matches!(
                    storage.restart_readback(owner()).await,
                    Err(StoreError::Backend(_))
                ),
                "{label}: readback"
            );
            let write = storage
                .transaction(owner(), Lane::Entities, |_| Ok(()))
                .await;
            assert!(
                matches!(write, Err(StoreError::Backend(_))),
                "{label}: write"
            );
            assert_eq!(snap(&root), broken, "{label}: nothing is repaired");
        }
        // The twin: the undamaged document loads, and so does one with an empty
        // restart state.
        std::fs::write(document_path(&root), &good).unwrap();
        assert!(fresh(&root).read(owner()).await.is_ok());
        edit(&root, |v| {
            v.as_object_mut().unwrap().remove("restart");
        });
        assert!(
            fresh(&root)
                .restart_readback(owner())
                .await
                .unwrap()
                .is_empty()
        );
    }

    // §1.2, §1.3: a readable but empty lineage cannot head a session, because the
    // document that carried it would be refused at its next load.
    #[tokio::test]
    async fn native_begin_refuses_an_empty_lineage_and_changes_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let data = acquire(dir.path());
        let root = root_of(&data);
        let storage = FileStorage::native(&data).unwrap();
        // A document exists, so a refused begin has a SHA and an inode to keep.
        storage
            .transaction(owner(), Lane::Claims, |u| {
                u.claim_lease(
                    &NewLease {
                        task: "t".into(),
                        agent: "a".into(),
                        run: "r".into(),
                    },
                    0,
                )
                .map(|_| ())
            })
            .await
            .unwrap();
        // A plain instance on the same root stands for the restore that wrote it.
        fresh(&root).restore_to_lineage("").await.unwrap();
        assert_eq!(std::fs::read_to_string(root.join(LINEAGE)).unwrap(), "");
        let before = snap(&root);
        assert!(before.0.is_some());
        let refused = begin(&storage).await;
        assert!(
            matches!(refused, Err(StoreError::Backend(_))),
            "{refused:?}"
        );
        assert_eq!(snap(&root), before);
        assert!(
            fresh(&root)
                .restart_readback(owner())
                .await
                .unwrap()
                .is_empty()
        );
        assert!(
            storage
                .native
                .as_ref()
                .unwrap()
                .state
                .active_session()
                .is_none()
        );
        // The twin: the same schedule under a lineage that is not empty publishes
        // a session, and the document loads again.
        let twin_dir = tempfile::tempdir().unwrap();
        let twin_data = acquire(twin_dir.path());
        let twin_root = root_of(&twin_data);
        let twin = FileStorage::native(&twin_data).unwrap();
        fresh(&twin_root)
            .restore_to_lineage("file-lineage-2")
            .await
            .unwrap();
        let session = begin(&twin).await.unwrap();
        assert_eq!(session.lineage, "file-lineage-2");
        let read = fresh(&twin_root).restart_readback(owner()).await.unwrap();
        assert_eq!(read.head_session(), Some(session));
    }

    // §1.6
    #[tokio::test]
    async fn native_begin_at_i64_max_is_counter_exhausted_and_unchanged() {
        assert_eq!(native::next_sequence(None).unwrap(), 1);
        assert_eq!(native::next_sequence(Some(1)).unwrap(), 2);
        assert_eq!(native::next_sequence(Some(i64::MAX - 1)).unwrap(), i64::MAX);
        assert!(matches!(
            native::next_sequence(Some(i64::MAX)),
            Err(StoreError::CounterExhausted)
        ));
        // A document cannot carry such a head: §1.2 requires the sequence to equal
        // the position, so reaching i64::MAX would take 2^63 sessions. A forged one
        // is refused at load, and the begin that meets it changes nothing.
        let dir = tempfile::tempdir().unwrap();
        let data = acquire(dir.path());
        let root = root_of(&data);
        let storage = FileStorage::native(&data).unwrap();
        begin(&storage).await.unwrap();
        drop(storage);
        edit(&root, |v| {
            v["restart"]["head"] = json!(i64::MAX);
            v["restart"]["history"][0]["sequence"] = json!(i64::MAX);
        });
        let forged = snap(&root);
        let storage = FileStorage::native(&data).unwrap();
        assert!(matches!(begin(&storage).await, Err(StoreError::Backend(_))));
        assert_eq!(snap(&root), forged);
    }

    #[test]
    fn a_restart_identity_is_redrawn_only_a_few_times() {
        let taken = vec![DiskSession {
            sequence: 1,
            identity: "a".repeat(32),
            lineage: FIRST_LINEAGE.into(),
            previous: None,
        }];
        let mut draws = 0;
        let drawn = native::draw_identity(&taken, || {
            draws += 1;
            if draws < 4 {
                "a".repeat(32)
            } else {
                "b".repeat(32)
            }
        })
        .unwrap();
        assert_eq!((draws, drawn), (4, "b".repeat(32)));
        let mut draws = 0;
        let refused = native::draw_identity(&taken, || {
            draws += 1;
            "a".repeat(32)
        });
        assert!(matches!(refused, Err(StoreError::Backend(_))));
        assert_eq!(draws, 4);
    }

    /// A native instance whose probe parks the writing thread at `park` until
    /// the test releases it, and tells the test when it got there.
    struct Parked {
        reached: mpsc::Receiver<()>,
        release: mpsc::Sender<()>,
    }

    fn parked(data: &Arc<DataDir>, park: PublishPoint) -> (Arc<FileStorage>, Parked) {
        let (reached_tx, reached) = mpsc::channel();
        let (release, release_rx) = mpsc::channel();
        let (reached_tx, release_rx) = (Mutex::new(reached_tx), Mutex::new(release_rx));
        let storage = FileStorage::native_with_probe(data, move |point| {
            if point == park {
                reached_tx.lock().unwrap().send(()).unwrap();
                release_rx.lock().unwrap().recv().unwrap();
            }
        })
        .unwrap();
        (Arc::new(storage), Parked { reached, release })
    }

    impl Parked {
        async fn reached(self) -> mpsc::Sender<()> {
            let Self { reached, release } = self;
            tokio::task::spawn_blocking(move || reached.recv_timeout(Duration::from_secs(20)))
                .await
                .unwrap()
                .expect("the write never reached the probe");
            release
        }
    }

    // §2.9
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn native_write_dropped_after_rename_is_published_and_active() {
        let dir = tempfile::tempdir().unwrap();
        let data = acquire(dir.path());
        let root = root_of(&data);
        let (storage, park) = parked(&data, PublishPoint::Renamed);
        let captured: Arc<Mutex<Option<RestartSession>>> = Arc::default();
        let task = tokio::spawn({
            let (storage, captured) = (storage.clone(), captured.clone());
            async move {
                storage
                    .transaction(owner(), Lane::Entities, move |u| {
                        let session = u.begin_restart_session()?;
                        *captured.lock().unwrap() = Some(session.clone());
                        Ok(session)
                    })
                    .await
            }
        });
        let release = park.reached().await;
        // The rename has returned and the closure is still inside the probe.
        let read = fresh(&root).restart_readback(owner()).await.unwrap();
        assert_eq!(read.head, Some(1), "head present");
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        release.send(()).unwrap();
        // The closure keeps the writer gate until its last local is dropped.
        let gate =
            tokio::time::timeout(Duration::from_secs(20), storage.writer.clone().lock_owned())
                .await
                .expect("the closure never finished");
        drop(gate);
        let session = captured.lock().unwrap().clone().expect("begin ran");
        let read = fresh(&root).restart_readback(owner()).await.unwrap();
        assert_eq!(read.head_session(), Some(session.clone()));
        storage.restart_elapsed(owner(), &session).await.unwrap();
    }

    // §2.9
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn native_custody_outlives_a_cancelled_write() {
        let dir = tempfile::tempdir().unwrap();
        let data = acquire(dir.path());
        let (storage, park) = parked(&data, PublishPoint::AfterWork);
        let task = tokio::spawn({
            let storage = storage.clone();
            async move { begin(&storage).await }
        });
        let release = park.reached().await;
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        drop(storage);
        drop(data);
        // Nothing is left but the blocking closure, and it still holds the lock.
        match DataDir::acquire_with_probe(&lock_path(dir.path()), &holder(), |_| Ok(true)) {
            Err(DataDirError::Held(who)) => {
                assert!(
                    who.contains("native-restart-test"),
                    "names the holder: {who}"
                )
            }
            other => panic!("acquire while blocked: {other:?}"),
        }
        release.send(()).unwrap();
        let deadline = std::time::Instant::now() + Duration::from_secs(20);
        loop {
            match DataDir::acquire_with_probe(&lock_path(dir.path()), &holder(), |_| Ok(true)) {
                Ok(_) => break,
                Err(DataDirError::Held(_)) if std::time::Instant::now() < deadline => {
                    tokio::time::sleep(Duration::from_millis(20)).await
                }
                Err(e) => panic!("the closure never released the lock: {e:?}"),
            }
        }
    }

    // §2.9
    #[tokio::test]
    async fn native_lineage_change_with_identical_head_refuses() {
        for restored in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let data = acquire(dir.path());
            let root = root_of(&data);
            let storage = FileStorage::native(&data).unwrap();
            let session = begin(&storage).await.unwrap();
            if restored {
                // A plain instance writes a new lineage and ends every lease.
                fresh(&root)
                    .restore_to_lineage("file-lineage-2")
                    .await
                    .unwrap();
            }
            // The lease is claimed under whichever lineage is current now.
            let lease = storage
                .transaction(owner(), Lane::Claims, |u| {
                    let ClaimOutcome::Granted(lease) = u.claim_lease(
                        &NewLease {
                            task: "t".into(),
                            agent: "a".into(),
                            run: "r".into(),
                        },
                        0,
                    )?
                    else {
                        panic!("held")
                    };
                    Ok(lease)
                })
                .await
                .unwrap();
            assert_eq!(lease.lineage != session.lineage, restored);
            let before = snap(&root);
            let outcome = {
                let (session, lease) = (session.clone(), lease.clone());
                caught(&storage, move |u| {
                    u.reserve_restart_binding(&session, &lease, &own())
                })
                .await
            };
            if restored {
                assert!(matches!(outcome, Err(StoreError::StaleEpoch)));
                assert_eq!(snap(&root), before);
                let elapsed = storage.restart_elapsed(owner(), &session).await;
                assert!(matches!(elapsed, Err(StoreError::StaleEpoch)));
            } else {
                // The twin: the same schedule under the lineage the session has.
                assert!(outcome.is_ok());
                storage.restart_elapsed(owner(), &session).await.unwrap();
            }
        }
    }

    // §2.9
    #[tokio::test]
    async fn native_failed_publication_never_activates_and_reacquires() {
        let dir = tempfile::tempdir().unwrap();
        let (root, failed) = {
            let data = acquire(dir.path());
            let root = root_of(&data);
            let storage = FileStorage::native(&data).unwrap();
            std::fs::create_dir_all(root.join("p-70")).unwrap();
            let captured: Arc<Mutex<Option<RestartSession>>> = Arc::default();
            let result = {
                let (captured, document) = (captured.clone(), document_path(&root));
                storage
                    .transaction(owner(), Lane::Entities, move |u| {
                        *captured.lock().unwrap() = Some(u.begin_restart_session()?);
                        // The rename onto a directory is what fails.
                        std::fs::create_dir(document).unwrap();
                        Ok(())
                    })
                    .await
            };
            assert!(matches!(result, Err(StoreError::Backend(_))), "{result:?}");
            let session = captured.lock().unwrap().clone().expect("begin ran");
            // Never active, so no observation can be built from it.
            assert!(
                storage
                    .native
                    .as_ref()
                    .unwrap()
                    .state
                    .active_session()
                    .is_none()
            );
            std::fs::remove_dir(document_path(&root)).unwrap();
            assert!(matches!(
                storage.restart_elapsed(owner(), &session).await,
                Err(StoreError::StaleEpoch)
            ));
            assert!(
                fresh(&root)
                    .restart_readback(owner())
                    .await
                    .unwrap()
                    .is_empty()
            );
            // The lock is burned all the same: a retry takes a new lock.
            assert!(matches!(begin(&storage).await, Err(StoreError::StaleEpoch)));
            assert!(matches!(
                storage.restart_elapsed(owner(), &session).await,
                Err(StoreError::StaleEpoch)
            ));
            (root, session)
        };
        let data = acquire(dir.path());
        let storage = FileStorage::native(&data).unwrap();
        let session = begin(&storage).await.unwrap();
        assert_eq!(session.sequence, 1, "the failed begin wrote no history");
        assert_eq!(session.previous, None);
        assert_ne!(session.identity, failed.identity);
        assert_eq!(
            fresh(&root).restart_readback(owner()).await.unwrap().head,
            Some(1)
        );
    }

    // §2.9
    #[tokio::test]
    async fn native_second_instance_on_one_root_refuses() {
        let dir = tempfile::tempdir().unwrap();
        let data = acquire(dir.path());
        let first = FileStorage::native(&data).unwrap();
        assert!(matches!(
            FileStorage::native(&data),
            Err(StoreError::StaleEpoch)
        ));
        assert!(matches!(
            FileStorage::native_with_probe(&data, |_| {}),
            Err(StoreError::StaleEpoch)
        ));
        drop(first);
        assert!(FileStorage::native(&data).is_ok());
        // A native instance never takes a restore: its lineage is the lock's.
        let native = FileStorage::native(&data);
        // (the first of the pair above was dropped at its statement's end)
        let native = native.unwrap();
        assert!(matches!(
            native.restore_to_lineage("file-lineage-2").await,
            Err(StoreError::StaleEpoch)
        ));
    }

    // IV-7 (§2.6)
    #[tokio::test]
    async fn armed_file_fence_refuses_a_latch_set_before_persist() {
        for native in [false, true] {
            for latched in [true, false] {
                let dir = tempfile::tempdir().unwrap();
                let data = acquire(dir.path());
                let (storage, root) = if native {
                    (FileStorage::native(&data).unwrap(), root_of(&data))
                } else {
                    (FileStorage::new(dir.path()), dir.path().to_path_buf())
                };
                let claim = |task: &'static str| {
                    move |u: &mut dyn UnitOfWork| {
                        u.claim_lease(
                            &NewLease {
                                task: task.into(),
                                agent: format!("a-{task}"),
                                run: format!("r-{task}"),
                            },
                            0,
                        )
                        .map(|_| ())
                    }
                };
                storage
                    .transaction(owner(), Lane::Claims, claim("seed"))
                    .await
                    .unwrap();
                let before = snap(&root);
                let (publish, latch, refused) = (
                    Arc::new(Mutex::new(())),
                    Arc::new(AtomicBool::new(false)),
                    Arc::new(AtomicBool::new(false)),
                );
                let result = {
                    let (publish, latch, refused) =
                        (publish.clone(), latch.clone(), refused.clone());
                    storage
                        .transaction(owner(), Lane::Claims, move |u| {
                            claim("armed")(u)?;
                            FileStorage::arm_commit_fence(publish.clone(), latch.clone(), refused);
                            if latched {
                                // The publisher's side: only ever under `publish`.
                                let _held = publish.lock().unwrap();
                                latch.store(true, Ordering::Release);
                            }
                            Ok(())
                        })
                        .await
                };
                let read = fresh(&root).read(owner()).await.unwrap();
                let lease = read.read_lease("armed").await.unwrap();
                if latched {
                    assert!(matches!(result, Err(StoreError::StaleEpoch)), "{result:?}");
                    assert!(refused.load(Ordering::Acquire));
                    assert_eq!(snap(&root), before, "native {native}");
                    assert!(lease.is_none());
                } else {
                    result.unwrap();
                    assert!(!refused.load(Ordering::Acquire));
                    assert_ne!(snap(&root), before);
                    assert!(lease.is_some());
                }
            }
        }
    }

    // EV-2a's backend half (§2.6(c), §2.7): `AfterWork` is before the fence is taken.
    #[tokio::test]
    async fn file_fence_refuses_a_latch_published_at_the_after_work_probe() {
        for latched in [true, false] {
            let dir = tempfile::tempdir().unwrap();
            let data = acquire(dir.path());
            let root = root_of(&data);
            let (publish, latch, refused) = (
                Arc::new(Mutex::new(())),
                Arc::new(AtomicBool::new(false)),
                Arc::new(AtomicBool::new(false)),
            );
            let storage = FileStorage::native_with_probe(&data, {
                let (publish, latch) = (publish.clone(), latch.clone());
                move |point| {
                    if latched && point == PublishPoint::AfterWork {
                        // The publisher's side, after the callback's last check. It
                        // takes `publish` itself, so the write must not hold it yet.
                        let _held = publish.lock().unwrap();
                        latch.store(true, Ordering::Release);
                    }
                }
            })
            .unwrap();
            let result = {
                let (publish, latch, refused) = (publish.clone(), latch.clone(), refused.clone());
                storage
                    .transaction(owner(), Lane::Entities, move |u| {
                        let session = u.begin_restart_session()?;
                        FileStorage::arm_commit_fence(publish, latch, refused);
                        Ok(session)
                    })
                    .await
            };
            let state = storage.native.as_ref().unwrap().state.clone();
            let read = fresh(&root).restart_readback(owner()).await.unwrap();
            if latched {
                assert!(matches!(result, Err(StoreError::StaleEpoch)), "{result:?}");
                assert!(refused.load(Ordering::Acquire));
                assert_eq!(snap(&root), Snap(None));
                assert!(state.active_session().is_none());
                assert!(read.is_empty());
            } else {
                // The twin: the same schedule without the publisher.
                let session = result.unwrap();
                assert!(!refused.load(Ordering::Acquire));
                assert_eq!(state.active_session(), Some(session));
                assert_eq!(read.head, Some(1));
            }
        }
    }

    // EV-2b's backend half (§2.6(c), §2.7)
    #[tokio::test]
    async fn file_fence_holds_publish_through_rename() {
        let dir = tempfile::tempdir().unwrap();
        let data = acquire(dir.path());
        let root = root_of(&data);
        let (publish, latch, refused) = (
            Arc::new(Mutex::new(())),
            Arc::new(AtomicBool::new(false)),
            Arc::new(AtomicBool::new(false)),
        );
        #[derive(Default)]
        struct Seen {
            blocked: Option<bool>,
            latch_at_return: Option<bool>,
            publisher: Option<std::thread::JoinHandle<()>>,
        }
        let seen: Arc<Mutex<Seen>> = Arc::default();
        let storage = FileStorage::native_with_probe(&data, {
            let (publish, latch, seen) = (publish.clone(), latch.clone(), seen.clone());
            move |point| {
                if point != PublishPoint::Renamed {
                    return;
                }
                let mut seen = seen.lock().unwrap();
                seen.blocked = Some(matches!(
                    publish.try_lock(),
                    Err(std::sync::TryLockError::WouldBlock)
                ));
                // The publisher blocks on the lock the write holds, so it cannot
                // have stored the latch by the time this probe returns: the latch
                // itself is read here, not assumed.
                let (held_by, stored_by) = (publish.clone(), latch.clone());
                seen.publisher = Some(std::thread::spawn(move || {
                    let _held = held_by.lock().unwrap();
                    stored_by.store(true, Ordering::Release);
                }));
                seen.latch_at_return = Some(latch.load(Ordering::Acquire));
            }
        })
        .unwrap();
        {
            let (publish, latch, refused) = (publish.clone(), latch.clone(), refused.clone());
            storage
                .transaction(owner(), Lane::Entities, move |u| {
                    FileStorage::arm_commit_fence(publish, latch, refused);
                    u.begin_restart_session().map(|_| ())
                })
                .await
                .unwrap();
        }
        let publisher = {
            let mut seen = seen.lock().unwrap();
            assert_eq!(seen.blocked, Some(true), "try_lock");
            assert_eq!(seen.latch_at_return, Some(false));
            seen.publisher.take().unwrap()
        };
        publisher.join().unwrap();
        // The latch came only after the write: it published, and was not refused.
        assert!(latch.load(Ordering::Acquire));
        assert!(!refused.load(Ordering::Acquire));
        assert_eq!(
            fresh(&root).restart_readback(owner()).await.unwrap().head,
            Some(1)
        );
    }

    // IV-8 (§2.6(a))
    #[test]
    fn file_fence_slot_never_outlives_its_write() {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .max_blocking_threads(1)
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let dir = tempfile::tempdir().unwrap();
            let storage = Arc::new(FileStorage::new(dir.path()));
            let threads: Arc<Mutex<Vec<std::thread::ThreadId>>> = Arc::default();
            // `arm`: whether the callback arms a fence whose latch is already set;
            // `how`: how the callback ends.
            let write = |arm: bool, how: &'static str| {
                let (storage, threads) = (storage.clone(), threads.clone());
                async move {
                    storage
                        .write(
                            owner(),
                            Lane::Claims,
                            Box::new(move |u| {
                                threads.lock().unwrap().push(std::thread::current().id());
                                u.claim_lease(
                                    &NewLease {
                                        task: format!("t-{how}-{arm}"),
                                        agent: format!("a-{how}-{arm}"),
                                        run: format!("r-{how}-{arm}"),
                                    },
                                    0,
                                )?;
                                if arm {
                                    FileStorage::arm_commit_fence(
                                        Arc::default(),
                                        Arc::new(AtomicBool::new(true)),
                                        Arc::default(),
                                    );
                                }
                                match how {
                                    "error" => Err(StoreError::Backend(Error::other("scripted"))),
                                    "panic" => panic!("scripted"),
                                    _ => Ok(()),
                                }
                            }),
                        )
                        .await
                }
            };
            // An armed write that errors, panics or is refused leaves no fence for
            // the unarmed write the same blocking thread runs next.
            assert!(matches!(
                write(true, "error").await,
                Err(StoreError::Backend(_))
            ));
            write(false, "plain").await.unwrap();
            let panicked = tokio::spawn(write(true, "panic")).await;
            assert!(panicked.unwrap_err().is_panic());
            write(false, "after-panic").await.unwrap();
            assert!(matches!(
                write(true, "refused").await,
                Err(StoreError::StaleEpoch)
            ));
            write(false, "after-refusal").await.unwrap();
            let threads = threads.lock().unwrap().clone();
            assert_eq!(threads.len(), 6);
            assert!(
                threads.iter().all(|id| *id == threads[0]),
                "one blocking thread"
            );
            let state = fresh(dir.path()).read(owner()).await.unwrap();
            let held: Vec<_> = state
                .read_leases()
                .await
                .unwrap()
                .into_iter()
                .map(|l| l.task)
                .collect();
            assert_eq!(
                held,
                [
                    "t-after-panic-false",
                    "t-after-refusal-false",
                    "t-plain-false"
                ]
            );
        });
    }
}
