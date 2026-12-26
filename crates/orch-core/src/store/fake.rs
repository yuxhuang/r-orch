//! In-memory v2 test double, enabled only by `test-support`.
//!
//! Cursor tokens retain only query bindings and sort keys, never snapshots.
//! They deliberately have no persistent or cross-backend representation.

use std::cmp::Reverse;
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, PoisonError};

use async_trait::async_trait;
use orch_domain::{GoalStatus, MessageStatus, TaskStatus};
use tokio::sync::Mutex as AsyncMutex;

use super::attention::*;
use super::*;
use crate::clock::{epoch_ms_from_iso, iso_from_epoch_ms};

mod finish;

type Rows = BTreeMap<(EntityKind, String), Record>;

#[derive(Clone, Default)]
struct Project {
    rows: Rows,
    finish_usage: BTreeMap<String, crate::RunUsage>,
    finish_results: BTreeMap<String, super::finish::RunResult>,
    finish_totals: super::finish::ProjectTotals,
    attention: attention::fake::AttentionState,
    events: events::fake::EventState,
    intents: intents::fake::IntentState,
    leases: leases::fake::LeaseState,
    request_keys: request_keys::fake::KeyState,
    retries: retries::fake::RetryState,
    positions: BTreeMap<EntityKind, u64>,
    allocations: BTreeMap<String, AllocationCounters>,
    bindings: BTreeMap<String, RunBinding>,
}

#[derive(Clone, Default)]
struct AllocationCounters {
    run_no: u64,
    attempt_no: u64,
}

#[derive(Clone)]
struct RunBinding {
    task: String,
    agent: String,
    run_no: u64,
    counted: bool,
    epoch: u64,
    attempt_no: Option<u64>,
}

#[derive(Clone, PartialEq, Eq, PartialOrd, Ord)]
enum Part {
    Number(i64),
    Position(u64),
    Text(String),
    Newest(Reverse<Option<String>>),
}

type Key = Vec<Part>;

struct Bookmark {
    project: String,
    filter: Filter,
    sort: Sort,
    key: Key,
}

#[derive(Default)]
struct Bookmarks {
    next: u64,
    entries: BTreeMap<String, Bookmark>,
}

/// Serializable writers and immutable snapshots, with no filesystem or clock.
pub struct FakeStorage {
    projects: AsyncMutex<BTreeMap<String, Project>>,
    bookmarks: Arc<Mutex<Bookmarks>>,
    /// Daemon-wide, so it lives beside the projects. Lock `projects` first.
    lineage: Mutex<String>,
    retry_state: retries::fake::RetryState,
}

impl Default for FakeStorage {
    fn default() -> Self {
        Self {
            projects: AsyncMutex::default(),
            bookmarks: Arc::default(),
            lineage: Mutex::new("fake-lineage-1".into()),
            retry_state: retries::fake::RetryState::default(),
        }
    }
}

struct View {
    caller: Caller,
    lineage: String,
    project: Project,
    bookmarks: Arc<Mutex<Bookmarks>>,
}

#[async_trait]
impl Storage for FakeStorage {
    async fn read(&self, caller: Caller) -> Result<Box<dyn ReadSnapshot>> {
        let project = self
            .projects
            .lock()
            .await
            .get(&caller.project)
            .cloned()
            .unwrap_or_else(|| Project {
                retries: self.retry_state.clone(),
                ..Project::default()
            });
        let lineage = self.lineage();
        Ok(Box::new(View {
            caller,
            lineage,
            project,
            bookmarks: self.bookmarks.clone(),
        }))
    }

    async fn write_daemon_owned(
        &self,
        caller: Caller,
        lane: Lane,
        work: WriteWork,
        _evidence: Arc<dyn CommitEvidence>,
    ) -> Result<()> {
        self.write(caller, lane, work).await
    }

    async fn write(&self, caller: Caller, _lane: Lane, work: WriteWork) -> Result<()> {
        let mut projects = self.projects.lock().await;
        let project = projects
            .get(&caller.project)
            .cloned()
            .unwrap_or_else(|| Project {
                retries: self.retry_state.clone(),
                ..Project::default()
            });
        let mut view = View {
            caller,
            lineage: self.lineage(),
            project,
            bookmarks: self.bookmarks.clone(),
        };
        work(&mut view)?;
        projects.insert(view.caller.project, view.project);
        Ok(())
    }
}

impl FakeStorage {
    /// Use a blob port for retry backing and publication/damage fault proofs.
    pub fn with_retry_blob_store<B: blob::BlobStore + 'static>(
        blobs: B,
        hash: fn(&[u8]) -> B::Hash,
        chunk_bytes: usize,
    ) -> Self {
        Self {
            retry_state: retries::fake::RetryState::with_blob_store(blobs, hash, chunk_bytes),
            ..Self::default()
        }
    }

    fn lineage(&self) -> String {
        self.lineage
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// Fixture authority only: stands for a restore, which starts a new lineage,
    /// ends every lease and keeps every epoch counter (R77, R138).
    pub async fn restore_to_lineage(&self, lineage: &str) {
        let mut projects = self.projects.lock().await;
        for project in projects.values_mut() {
            project.leases.end_all();
        }
        *self.lineage.lock().unwrap_or_else(PoisonError::into_inner) = lineage.into();
    }
}

impl View {
    fn validate_allocations(&self) -> Result<()> {
        let damaged =
            || StoreError::Backend(crate::Error::other("invalid claimed Run allocation state"));
        let mut numbers = std::collections::BTreeSet::new();
        let mut attempts = std::collections::BTreeSet::new();
        let mut epochs = std::collections::BTreeSet::new();
        for marks in self.project.allocations.values() {
            if marks.run_no > i64::MAX as u64 || marks.attempt_no > i64::MAX as u64 {
                return Err(damaged());
            }
        }
        for (id, binding) in &self.project.bindings {
            let Some(Record {
                entity: Entity::Run(run),
                ..
            }) = self.project.rows.get(&(EntityKind::Run, id.clone()))
            else {
                return Err(damaged());
            };
            let Some(marks) = self.project.allocations.get(&binding.task) else {
                return Err(damaged());
            };
            if run.task_id != binding.task
                || run.agent_id != binding.agent
                || binding.run_no > marks.run_no
                || binding.counted != binding.attempt_no.is_some()
                || binding.attempt_no.is_some_and(|n| n > marks.attempt_no)
                || !numbers.insert((&binding.task, binding.run_no))
                || !epochs.insert((&binding.task, binding.epoch))
                || binding
                    .attempt_no
                    .is_some_and(|n| !attempts.insert((&binding.task, n)))
            {
                return Err(damaged());
            }
        }
        Ok(())
    }

    fn get_row(&self, kind: EntityKind, id: &str) -> Option<Record> {
        self.project.rows.get(&(kind, id.into())).cloned()
    }

    fn checked(&self, kind: EntityKind, id: &str, expected: Revision) -> Result<Record> {
        let row = self.get_row(kind, id);
        if row.as_ref().map(|r| r.revision) != Some(expected) {
            return Err(StoreError::StaleRevision {
                kind,
                id: id.into(),
                expected,
                actual: row.map(|r| r.revision),
            });
        }
        row.ok_or(StoreError::StaleRevision {
            kind,
            id: id.into(),
            expected,
            actual: None,
        })
    }

    fn next_position(&self, kind: EntityKind) -> Result<u64> {
        self.project
            .positions
            .get(&kind)
            .copied()
            .unwrap_or(0)
            .checked_add(1)
            .ok_or(StoreError::CounterExhausted)
    }

    fn store_row(&mut self, row: Record) -> Record {
        self.project
            .rows
            .insert((row.entity.kind(), row.entity.id().into()), row.clone());
        row
    }

    fn page(&self, filter: &Filter, request: &PageRequest) -> Result<Page<Record>> {
        request.validate()?;
        validate_filter(filter)?;
        validate_sort(filter, request.sort)?;
        let after = if let Some(cursor) = &request.cursor {
            let bookmarks = self
                .bookmarks
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            let bookmark = bookmarks
                .entries
                .get(cursor.as_str())
                .ok_or(StoreError::InvalidCursor)?;
            if bookmark.project != self.caller.project
                || &bookmark.filter != filter
                || bookmark.sort != request.sort
            {
                return Err(StoreError::InvalidCursor);
            }
            Some(bookmark.key.clone())
        } else {
            None
        };
        let mut rows: Vec<_> = self
            .project
            .rows
            .values()
            .filter(|row| matches_filter(&row.entity, filter))
            .map(|row| (sort_key(row, request.sort, filter), row.clone()))
            .collect();
        let total = request.with_count.then_some(rows.len() as u64);
        rows.sort_by(|a, b| a.0.cmp(&b.0));
        if let Some(key) = after {
            rows.retain(|(k, _)| k > &key);
        }
        let more = rows.len() > request.limit;
        rows.truncate(request.limit);
        let next_cursor = if more {
            let mut bookmarks = self
                .bookmarks
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            bookmarks.next = bookmarks
                .next
                .checked_add(1)
                .ok_or(StoreError::CounterExhausted)?;
            let token = format!("fake:{}", bookmarks.next);
            let key = rows.last().ok_or(StoreError::InvalidCursor)?.0.clone();
            bookmarks.entries.insert(
                token.clone(),
                Bookmark {
                    project: self.caller.project.clone(),
                    filter: filter.clone(),
                    sort: request.sort,
                    key,
                },
            );
            Some(Cursor::new(token)?)
        } else {
            None
        };
        Ok(Page {
            items: rows.into_iter().map(|(_, row)| row).collect(),
            next_cursor,
            total,
        })
    }
}

impl super::expiry::ExpiryRead for View {}
impl super::expiry::ExpiryWrite for View {}

#[async_trait]
impl ReadSnapshot for View {
    fn caller(&self) -> &Caller {
        &self.caller
    }
    async fn get(&self, kind: EntityKind, id: &str) -> Result<Option<Record>> {
        Ok(self.get_row(kind, id))
    }
    async fn list(&self, filter: &Filter, page: &PageRequest) -> Result<Page<Record>> {
        self.page(filter, page)
    }
}

impl UnitOfWork for View {
    fn caller(&self) -> &Caller {
        &self.caller
    }
    fn get(&self, kind: EntityKind, id: &str) -> Result<Option<Record>> {
        Ok(self.get_row(kind, id))
    }
    fn list(&self, filter: &Filter, page: &PageRequest) -> Result<Page<Record>> {
        self.page(filter, page)
    }

    fn create(&mut self, entity: Entity) -> Result<Record> {
        let (kind, id) = (entity.kind(), entity.id());
        if self.get_row(kind, id).is_some() {
            return Err(StoreError::AlreadyExists {
                kind,
                id: id.into(),
            });
        }
        if kind == EntityKind::Task
            && let Some(row) = self
                .project
                .rows
                .values()
                .find(|r| r.entity.kind() == kind && r.entity.id().eq_ignore_ascii_case(id))
        {
            return Err(StoreError::IdAlias {
                existing: row.entity.id().into(),
                requested: id.into(),
            });
        }
        entity.validate_storage_input()?;
        if entity.kind() == EntityKind::Context {
            self.caller.validate_context_provenance()?;
        }
        let position = self.next_position(kind)?;
        self.project.positions.insert(kind, position);
        Ok(self.store_row(Record {
            entity,
            revision: Revision::ONE,
            position,
        }))
    }

    fn update(&mut self, entity: Entity, expected: Revision) -> Result<Record> {
        let old = self.checked(entity.kind(), entity.id(), expected)?;
        if let Entity::Run(run) = &entity
            && let Some(binding) = self.project.bindings.get(&run.id)
            && (binding.task != run.task_id || binding.agent != run.agent_id)
        {
            return Err(StoreError::Unrepresentable);
        }
        entity.validate_storage_input()?;
        let revision = old.revision.next()?;
        Ok(self.store_row(Record {
            entity,
            revision,
            position: old.position,
        }))
    }

    fn delete(&mut self, kind: EntityKind, id: &str, expected: Revision) -> Result<()> {
        self.checked(kind, id, expected)?;
        self.project.rows.remove(&(kind, id.into()));
        if kind == EntityKind::Run {
            self.project.bindings.remove(id);
            self.project.finish_usage.remove(id);
        }
        Ok(())
    }

    fn move_to_end(&mut self, kind: EntityKind, id: &str, expected: Revision) -> Result<Record> {
        let old = self.checked(kind, id, expected)?;
        let revision = old.revision.next()?;
        let position = self.next_position(kind)?;
        self.project.positions.insert(kind, position);
        Ok(self.store_row(Record {
            revision,
            position,
            ..old
        }))
    }
}

fn matches_filter(entity: &Entity, filter: &Filter) -> bool {
    match (entity, filter) {
        (Entity::Task(v), Filter::Tasks { status, goal }) => {
            status.is_none_or(|s| s == v.status)
                && goal.as_ref().is_none_or(|g| v.goal_id.as_ref() == Some(g))
        }
        (Entity::Goal(v), Filter::Goals { status }) => status.is_none_or(|s| s == v.status),
        (Entity::Agent(_), Filter::Agents)
        | (Entity::Team(_), Filter::Teams)
        | (Entity::Config(_), Filter::Config)
        | (Entity::Template(_), Filter::Templates) => true,
        (
            Entity::Run(v),
            Filter::Runs {
                task,
                agent,
                finished_since,
            },
        ) => {
            task.as_ref().is_none_or(|t| t == &v.task_id)
                && agent.as_ref().is_none_or(|a| a == &v.agent_id)
                && finished_since.is_none_or(|(as_of, since)| {
                    let cutoff = as_of.saturating_sub(i64::try_from(since).unwrap_or(i64::MAX));
                    v.finished_at
                        .as_deref()
                        .and_then(finish_instant)
                        .is_none_or(|finished| finished >= cutoff)
                })
        }
        (
            Entity::Message(v),
            Filter::Messages {
                recipient,
                participant,
            },
        ) => {
            recipient
                .as_ref()
                .is_none_or(|r| v.to_agent_id.as_ref() == Some(r))
                && participant
                    .as_ref()
                    .is_none_or(|p| &v.from_agent_id == p || v.to_agent_id.as_ref() == Some(p))
        }
        (Entity::Context(v), Filter::Context { live_at }) => live_at
            .as_ref()
            .is_none_or(|now| v.expires_at.as_ref().is_none_or(|expiry| expiry >= now)),
        (Entity::Message(v), Filter::PendingMessages { recipient, now }) => {
            v.status == MessageStatus::Pending
                && v.to_agent_id.as_ref() == Some(recipient)
                && v.expires_at.as_ref().is_none_or(|expiry| expiry >= now)
        }
        _ => false,
    }
}

/// The storage projection of a time string (spec "Time and unsigned integers"),
/// restated for the double: UTC milliseconds for an RFC 3339 `date-time` of whole
/// milliseconds in years 0000 to 9999-12-30T22:00:00.999Z, else `None`. The
/// arithmetic is [`epoch_ms_from_iso`], which accepts a wider grammar, so the
/// narrower shape and the calendar are checked first. The conformance suite
/// holds this to the SQLite codec's answer.
fn finish_instant(text: &str) -> Option<i64> {
    let b = text.as_bytes();
    let digits = |part: Option<&[u8]>| part.is_some_and(|part| part.iter().all(u8::is_ascii_digit));
    let shaped = b.len() >= 20
        && [(4, b'-'), (7, b'-'), (13, b':'), (16, b':')]
            .iter()
            .all(|&(at, c)| b[at] == c)
        && matches!(b[10], b'T' | b't')
        && [0..4, 5..7, 8..10, 11..13, 14..16, 17..19]
            .into_iter()
            .all(|at| digits(b.get(at)))
        && &b[11..13] <= b"23".as_slice();
    if !shaped {
        return None;
    }
    let mut offset = &b[19..];
    if let Some(rest) = offset.strip_prefix(b".") {
        let len = rest.iter().take_while(|c| c.is_ascii_digit()).count();
        if rest[..len].iter().skip(3).any(|c| *c != b'0') {
            return None;
        }
        offset = &rest[len..];
    }
    if !(matches!(offset, b"Z" | b"z") || (offset.len() == 6 && offset[3] == b':')) {
        return None;
    }
    // A day the month lacks rolls forward, so it does not format back.
    let date = text.get(..10)?;
    if !iso_from_epoch_ms(epoch_ms_from_iso(date)?).starts_with(date) {
        return None;
    }
    let instant = epoch_ms_from_iso(text)?;
    (-62_167_219_200_000..=253_402_207_200_999)
        .contains(&instant)
        .then_some(instant)
}

/// Refusals that need no row.
fn validate_filter(filter: &Filter) -> Result<()> {
    if matches!(
        filter,
        Filter::Messages {
            recipient: Some(_),
            participant: Some(_),
        }
    ) {
        return Err(StoreError::InvalidPage(
            "recipient and participant cannot be combined".into(),
        ));
    }
    Ok(())
}

fn validate_sort(filter: &Filter, sort: Sort) -> Result<()> {
    let kind = filter.kind();
    if sort == Sort::Attempt {
        return if matches!(filter, Filter::Runs { task: Some(_), .. }) {
            Ok(())
        } else {
            Err(StoreError::InvalidPage(
                "Attempt requires a task-scoped Runs filter".into(),
            ))
        };
    }
    let valid = matches!(sort, Sort::Default | Sort::Id)
        || match kind {
            EntityKind::Task => matches!(
                sort,
                Sort::Position | Sort::Priority | Sort::CreatedAt | Sort::UpdatedAt
            ),
            EntityKind::Goal => sort == Sort::CreatedAt,
            EntityKind::Agent | EntityKind::Team => sort == Sort::Name,
            EntityKind::Run
            | EntityKind::Message
            | EntityKind::Context
            | EntityKind::Config
            | EntityKind::Template => false,
        };
    if valid {
        Ok(())
    } else {
        Err(StoreError::InvalidPage(format!(
            "{sort:?} is not supported for {kind:?}"
        )))
    }
}

fn sort_key(row: &Record, sort: Sort, filter: &Filter) -> Key {
    use Part::*;
    let mut key = match (sort, &row.entity) {
        (Sort::Id, _) => vec![],
        (Sort::Position, _) => vec![Position(row.position)],
        (Sort::Priority, Entity::Task(v)) => vec![Number(v.priority), Position(row.position)],
        (Sort::CreatedAt, Entity::Task(v)) => {
            vec![Text(v.created_at.clone()), Position(row.position)]
        }
        (Sort::UpdatedAt, Entity::Task(v)) => vec![
            Newest(Reverse(Some(v.updated_at.clone()))),
            Position(row.position),
        ],
        (Sort::CreatedAt, Entity::Goal(v)) => {
            vec![Text(v.created_at.clone()), Position(row.position)]
        }
        (Sort::Name, Entity::Agent(v)) => vec![Text(v.name.clone()), Position(row.position)],
        (Sort::Name, Entity::Team(v)) => vec![Text(v.name.clone())],
        (_, Entity::Task(v)) => vec![
            Number(match v.status {
                TaskStatus::InProgress => 0,
                TaskStatus::Retrying => 1,
                TaskStatus::Review => 2,
                TaskStatus::Todo => 3,
                TaskStatus::Done => 4,
                TaskStatus::Failed => 5,
                TaskStatus::Cancelled => 6,
            }),
            Newest(Reverse(Some(v.updated_at.clone()))),
            Position(row.position),
        ],
        (_, Entity::Goal(v)) => vec![
            Number(match v.status {
                GoalStatus::Active => 0,
                GoalStatus::Paused => 1,
                GoalStatus::Achieved => 2,
                GoalStatus::Abandoned => 3,
            }),
            Newest(Reverse(v.updated_at.clone())),
            Position(row.position),
        ],
        (_, Entity::Agent(_)) => vec![Position(row.position)],
        (_, Entity::Team(v)) => vec![Text(v.created_at.clone())],
        (Sort::Attempt, Entity::Run(v)) => vec![Number(-i64::from(v.attempt))],
        (_, Entity::Run(v)) if matches!(filter, Filter::Runs { task: Some(_), .. }) => {
            vec![Number(-i64::from(v.attempt))]
        }
        (_, Entity::Run(v)) => vec![Newest(Reverse(Some(v.started_at.clone())))],
        (_, Entity::Message(v)) => vec![Text(v.created_at.clone()), Position(row.position)],
        (_, Entity::Context(_) | Entity::Config(_) | Entity::Template(_)) => vec![],
    };
    key.push(Text(row.entity.id().into()));
    key
}

#[async_trait]
impl leases::LeaseRead for View {
    async fn read_lease(&self, task: &str) -> Result<Option<leases::Lease>> {
        Ok(self.project.leases.by_task(task))
    }
    async fn read_agent_lease(&self, agent: &str) -> Result<Option<leases::Lease>> {
        Ok(self.project.leases.by_agent(agent))
    }
    async fn read_leases(&self) -> Result<Vec<leases::Lease>> {
        Ok(self.project.leases.all())
    }
    async fn read_lease_page(
        &self,
        after: Option<&str>,
        limit: usize,
    ) -> Result<Vec<leases::Lease>> {
        self.project.leases.page(after, limit)
    }
}

impl leases::LeaseWrite for View {
    fn allocate_claimed_run(
        &mut self,
        run: orch_domain::Run,
        now_ms: i64,
    ) -> Result<leases::ClaimedRunOutcome> {
        let saved = self.project.clone();
        let result = (|| {
            self.validate_allocations()?;
            let new = leases::NewLease {
                task: run.task_id.clone(),
                agent: run.agent_id.clone(),
                run: run.id.clone(),
            };
            let lease = match self.project.leases.claim(&self.lineage, &new, now_ms)? {
                leases::ClaimOutcome::Held(lease) => {
                    return Ok(leases::ClaimedRunOutcome::Held(lease));
                }
                leases::ClaimOutcome::Granted(lease) => lease,
            };
            self.project.leases.check(
                &self.caller,
                &self.lineage,
                leases::fake::By::Task(&new.task),
                &lease.lineage,
                lease.epoch,
            )?;
            if self
                .project
                .bindings
                .values()
                .any(|binding| binding.task == new.task && binding.epoch >= lease.epoch)
            {
                return Err(StoreError::Backend(crate::Error::other(
                    "invalid claimed Run epoch counter",
                )));
            }
            let record = self.create(Entity::Run(Box::new(run)))?;
            let counters = self
                .project
                .allocations
                .get(&new.task)
                .cloned()
                .unwrap_or_default();
            let next = |last: u64| {
                last.checked_add(1)
                    .filter(|n| *n <= i64::MAX as u64)
                    .ok_or(StoreError::CounterExhausted)
            };
            let run_no = next(counters.run_no)?;
            let attempt_no = next(counters.attempt_no)?;
            self.project
                .allocations
                .insert(new.task.clone(), AllocationCounters { run_no, attempt_no });
            self.project.bindings.insert(
                new.run,
                RunBinding {
                    task: new.task,
                    agent: new.agent,
                    run_no,
                    counted: true,
                    epoch: lease.epoch,
                    attempt_no: Some(attempt_no),
                },
            );
            Ok(leases::ClaimedRunOutcome::Granted { lease, record })
        })();
        if result.is_err() {
            self.project = saved;
        }
        result
    }
    fn claim_lease(&mut self, new: &leases::NewLease, now_ms: i64) -> Result<leases::ClaimOutcome> {
        self.project.leases.claim(&self.lineage, new, now_ms)
    }
    fn renew_lease(
        &mut self,
        task: &str,
        lineage: &str,
        epoch: u64,
        now_ms: i64,
    ) -> Result<leases::Lease> {
        self.project
            .leases
            .renew(&self.caller, &self.lineage, task, lineage, epoch, now_ms)
    }
    fn release_lease(&mut self, task: &str, lineage: &str, epoch: u64) -> Result<leases::Lease> {
        self.project
            .leases
            .release(&self.caller, &self.lineage, task, lineage, epoch)
    }
    fn get_lease(&self, task: &str) -> Result<Option<leases::Lease>> {
        Ok(self.project.leases.by_task(task))
    }
    fn get_agent_lease(&self, agent: &str) -> Result<Option<leases::Lease>> {
        Ok(self.project.leases.by_agent(agent))
    }
    fn list_leases(&self) -> Result<Vec<leases::Lease>> {
        Ok(self.project.leases.all())
    }
}

#[async_trait]
impl events::EventRead for View {
    async fn read_events(
        &self,
        run: &str,
        after_seq: u64,
        limit: usize,
    ) -> Result<Vec<events::SequencedEvent>> {
        self.project.events.read(run, after_seq, limit)
    }
    async fn read_events_tail(
        &self,
        run: &str,
        count: usize,
    ) -> Result<Vec<events::SequencedEvent>> {
        self.project.events.tail(run, count)
    }
    async fn read_event_gaps(&self, run: &str) -> Result<Vec<events::EventGap>> {
        Ok(self.project.events.gaps(run))
    }
}

impl events::EventWrite for View {
    fn append_events(
        &mut self,
        run: &str,
        lineage: &str,
        epoch: u64,
        batch: &[events::SequencedEvent],
    ) -> Result<events::AppendResult> {
        self.project.leases.check(
            &self.caller,
            &self.lineage,
            leases::fake::By::Run(run),
            lineage,
            epoch,
        )?;
        self.project.events.append(run, batch)
    }
    fn record_event_gap(&mut self, run: &str, after_seq: u64, dropped: u64) -> Result<()> {
        self.project.events.gap(run, after_seq, dropped)
    }
    fn prune_events(&mut self, run: &str, max_rows: usize) -> Result<events::PruneResult> {
        self.project.events.prune(run, max_rows)
    }
}

#[async_trait]
impl intents::IntentRead for View {
    async fn read_intent(&self, id: u64) -> Result<Option<intents::Intent>> {
        Ok(self.project.intents.get(id))
    }
    async fn read_pending_intents(&self, after: u64, limit: usize) -> Result<Vec<intents::Intent>> {
        self.project.intents.pending(after, limit)
    }
}

impl intents::IntentWrite for View {
    fn add_intent(
        &mut self,
        payload: &intents::IntentPayload,
        now_ms: i64,
    ) -> Result<intents::Intent> {
        payload.validate()?;
        if let Some(run) = payload.run() {
            // The lease of that run, as this unit of work sees it, under the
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
                leases::fake::By::Task(&lease.task),
                &lease.lineage,
                lease.epoch,
            )?;
        }
        self.project.intents.add(payload, now_ms)
    }
    fn finish_intent(&mut self, id: u64, now_ms: i64) -> Result<intents::FinishOutcome> {
        self.project.intents.finish(id, now_ms)
    }
    fn delete_finished_intents(&mut self, now_ms: i64, max_rows: usize) -> Result<usize> {
        self.project.intents.delete_finished(now_ms, max_rows)
    }
    fn get_intent(&self, id: u64) -> Result<Option<intents::Intent>> {
        Ok(self.project.intents.get(id))
    }
    fn list_pending_intents(&self, after: u64, limit: usize) -> Result<Vec<intents::Intent>> {
        self.project.intents.pending(after, limit)
    }
}

impl request_keys::RequestKeyWrite for View {
    fn check_request_key(
        &self,
        scope: &request_keys::RequestScope,
        op: &str,
        req_sha256: &str,
        now_ms: i64,
    ) -> Result<request_keys::KeyCheck> {
        scope.check_caller(&self.caller)?;
        self.project
            .request_keys
            .check(scope, op, req_sha256, now_ms)
    }
    fn store_request_key(
        &mut self,
        scope: &request_keys::RequestScope,
        op: &str,
        req_sha256: &str,
        result: &str,
        now_ms: i64,
    ) -> Result<()> {
        scope.check_caller(&self.caller)?;
        self.project
            .request_keys
            .store(scope, op, req_sha256, result, now_ms)
    }
    fn delete_expired_request_keys(&mut self, now_ms: i64, max_rows: usize) -> Result<usize> {
        self.project.request_keys.delete_expired(now_ms, max_rows)
    }
}

#[async_trait]
impl retries::RetryRead for View {
    async fn read_retry(&self, task: &str) -> Result<Option<retries::Retry>> {
        let rows = self.project.retries.clone();
        let task = task.to_owned();
        retry_read(move || rows.get(&task)).await
    }
    async fn read_due_retries(&self, now_ms: i64, limit: usize) -> Result<Vec<retries::Retry>> {
        let rows = self.project.retries.clone();
        retry_read(move || rows.due(now_ms, limit)).await
    }
    async fn read_retries(
        &self,
        after: Option<&retries::RetryCursor>,
        limit: usize,
    ) -> Result<retries::RetryPage> {
        let rows = self.project.retries.clone();
        let after = after.cloned();
        retry_read(move || rows.page(after.as_ref(), limit)).await
    }
}

// A disk-backed fake resolves retry blobs synchronously; keep that work off
// the executor while retaining the snapshot's cloned state.
async fn retry_read<T: Send + 'static>(
    work: impl FnOnce() -> Result<T> + Send + 'static,
) -> Result<T> {
    finish_retry_read(tokio::task::spawn_blocking(work).await)
}

fn finish_retry_read<T>(
    joined: std::result::Result<Result<T>, tokio::task::JoinError>,
) -> Result<T> {
    match joined {
        Ok(result) => result,
        Err(error) if error.is_panic() => std::panic::resume_unwind(error.into_panic()),
        Err(error) => Err(StoreError::Backend(crate::Error::Io {
            context: "cannot join memory reference retry read".into(),
            path: None,
            source: std::io::Error::other(error),
        })),
    }
}

impl retries::RetryWrite for View {
    fn put_retry(&mut self, retry: &retries::Retry) -> Result<()> {
        self.project.retries.put(retry)
    }
    fn delete_retry(&mut self, task: &str) -> Result<bool> {
        Ok(self.project.retries.delete(task))
    }
    fn get_retry(&self, task: &str) -> Result<Option<retries::Retry>> {
        self.project.retries.get(task)
    }
    fn retry_point(&self, task: &str) -> Result<Option<(i64, Option<DiagnosticClass>)>> {
        Ok(self.project.retries.point(task))
    }
    fn due_retries(&self, now_ms: i64, limit: usize) -> Result<Vec<retries::Retry>> {
        self.project.retries.due(now_ms, limit)
    }
    fn list_retries(
        &self,
        after: Option<&retries::RetryCursor>,
        limit: usize,
    ) -> Result<retries::RetryPage> {
        self.project.retries.page(after, limit)
    }
}

#[async_trait]
impl AttentionRead for View {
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
impl AttentionWrite for View {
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
        let row = self
            .project
            .attention
            .open(&self.caller.project, facts, at)?;
        Ok(row)
    }
    fn ack_attention(&mut self, id: u64, expected: Revision, at: i64) -> Result<Attention> {
        let identity = match &self.caller.principal {
            Principal::Owner { identity }
            | Principal::Worker { identity }
            | Principal::Task { identity, .. } => identity,
        };
        let row = self.project.attention.ack(id, expected, identity, at)?;
        Ok(row)
    }
    fn resolve_attention(
        &mut self,
        id: u64,
        expected: Revision,
        reason: ResolutionReason,
        at: i64,
    ) -> Result<Attention> {
        let row = self.project.attention.resolve(id, expected, reason, at)?;
        Ok(row)
    }
    fn expire_attention(&mut self, cutoff: i64, limit: usize) -> Result<usize> {
        let count = self.project.attention.expire(cutoff, limit)?;
        Ok(count)
    }
}

#[cfg(test)]
mod tests;

#[async_trait]
impl retries::stream::RetryTextRead for View {
    async fn read_retry_text(
        &self,
        after: Option<&retries::RetryCursor>,
        limit: usize,
        mut sink: Box<dyn retries::stream::RetryTextSink>,
        cancellation: tokio_util::sync::CancellationToken,
    ) -> retries::stream::Result<retries::stream::RetryTextPage> {
        use retries::stream::*;
        let cancel = cancellation.child_token();
        let _guard = cancel.clone().drop_guard();
        check_cancel(&cancel)?;
        let state = self.project.retries.clone();
        let admission = state.admission();
        let permit = admission.reserve(
            1024usize
                .checked_add(after.map_or(0, |c| c.task.len()))
                .ok_or(RetryStreamError::Resource)?,
        )?;
        let after = after
            .map(|c| {
                Ok::<_, RetryStreamError>(retries::RetryCursor {
                    task: copy_text(&c.task)?,
                    due_at: c.due_at,
                })
            })
            .transpose()?;
        let worker_cancel = cancel.clone();
        let result = tokio::task::spawn_blocking(move || {
            let _permit = permit;
            state.stream_page(after.as_ref(), limit, sink.as_mut(), &worker_cancel)
        })
        .await
        .map_err(|_| {
            RetryStreamError::Store(StoreError::Backend(crate::Error::other(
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
    use crate::store::{Principal, StorageExt};
    use crate::test_support::make_task;

    #[tokio::test]
    async fn permanent_input_refusal_preserves_operations_and_transaction() {
        let storage = FakeStorage::default();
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
}

#[cfg(test)]
mod claimed_run_tests {
    use super::*;
    use crate::store::leases::{ClaimOutcome, ClaimedRunOutcome, LeaseWrite, NewLease};

    fn view() -> View {
        View {
            caller: Caller {
                project: "p".into(),
                principal: Principal::Owner {
                    identity: "synthetic".into(),
                },
            },
            lineage: "synthetic".into(),
            project: Project::default(),
            bookmarks: Arc::default(),
        }
    }
    fn run(id: &str) -> orch_domain::Run {
        orch_domain::Run {
            id: id.into(),
            task_id: "t".into(),
            agent_id: "a".into(),
            attempt: 10,
            ..crate::test_support::make_run()
        }
    }
    fn allocate(view: &mut View, run: orch_domain::Run) -> (leases::Lease, Record) {
        match view.allocate_claimed_run(run, 0).unwrap() {
            ClaimedRunOutcome::Granted { lease, record } => (lease, record),
            ClaimedRunOutcome::Held(_) => panic!("held"),
        }
    }
    fn imported() -> View {
        let mut view = view();
        for (number, counted, attempt) in [
            (1, true, Some(1)),
            (2, true, Some(2)),
            (3, false, None),
            (4, true, Some(5)),
        ] {
            let run = run(&format!("imported-{number}"));
            view.create(Entity::Run(Box::new(run.clone()))).unwrap();
            let ClaimOutcome::Granted(lease) = view
                .claim_lease(
                    &NewLease {
                        task: "t".into(),
                        agent: "a".into(),
                        run: run.id.clone(),
                    },
                    0,
                )
                .unwrap()
            else {
                panic!("held")
            };
            view.release_lease("t", &lease.lineage, lease.epoch)
                .unwrap();
            view.project.bindings.insert(
                run.id,
                RunBinding {
                    task: "t".into(),
                    agent: "a".into(),
                    run_no: number,
                    counted,
                    epoch: number,
                    attempt_no: attempt,
                },
            );
        }
        view.project.allocations.insert(
            "t".into(),
            AllocationCounters {
                run_no: 4,
                attempt_no: 5,
            },
        );
        view
    }

    #[test]
    fn claimed_run_tuple_and_counters_follow_the_grant() {
        let mut view = view();
        let owner = view.caller.clone();
        for field in 0..4 {
            view.caller.principal = Principal::Task {
                identity: "synthetic".into(),
                task: if field == 0 { "other" } else { "t" }.into(),
                run: if field == 1 { "other" } else { "first" }.into(),
                lineage: if field == 2 {
                    "other".into()
                } else {
                    view.lineage.clone()
                },
                epoch: if field == 3 { 0 } else { 1 },
            };
            assert!(matches!(
                view.allocate_claimed_run(run("first"), 0),
                Err(StoreError::StaleEpoch)
            ));
            assert!(view.project.rows.is_empty());
            assert!(view.get_lease("t").unwrap().is_none());
        }
        view.caller = owner;
        let (lease, record) = allocate(&mut view, run("first"));
        let binding = &view.project.bindings["first"];
        assert_eq!(
            (
                binding.run_no,
                binding.counted,
                binding.epoch,
                binding.attempt_no
            ),
            (1, true, 1, Some(1))
        );
        assert_eq!(record.entity, Entity::Run(Box::new(run("first"))));
        for released in [false, true] {
            if released {
                view.release_lease("t", &lease.lineage, lease.epoch)
                    .unwrap();
            }
            let before = view.project.rows[&(EntityKind::Run, "first".into())].clone();
            for task in [true, false] {
                let mut changed = run("first");
                if task {
                    changed.task_id = "other".into();
                } else {
                    changed.agent_id = "other".into();
                }
                let error = view
                    .update(Entity::Run(Box::new(changed)), before.revision)
                    .unwrap_err();
                assert!(matches!(error, StoreError::Unrepresentable));
                assert_eq!(format!("{error:?}"), "Unrepresentable");
                assert_eq!(error.to_string(), "input cannot be represented by storage");
                assert_eq!(
                    view.project.rows[&(EntityKind::Run, "first".into())],
                    before
                );
            }
            view.update(Entity::Run(Box::new(run("first"))), before.revision)
                .unwrap();
        }
        allocate(&mut view, run("second"));
        assert_eq!(
            (
                view.project.allocations["t"].run_no,
                view.project.allocations["t"].attempt_no
            ),
            (2, 2)
        );
        let mut other = run("other");
        other.task_id = "other".into();
        other.agent_id = "other".into();
        allocate(&mut view, other);
        assert_eq!(
            (
                view.project.allocations["other"].run_no,
                view.project.allocations["other"].attempt_no
            ),
            (1, 1)
        );
        let held = view.get_lease("t").unwrap().unwrap();
        view.release_lease("t", &held.lineage, held.epoch).unwrap();
        let first_revision = view.project.rows[&(EntityKind::Run, "first".into())].revision;
        view.delete(EntityKind::Run, "first", first_revision)
            .unwrap();
        view.delete(EntityKind::Run, "second", Revision::ONE)
            .unwrap();
        assert!(!view.project.bindings.contains_key("first"));
        assert!(!view.project.bindings.contains_key("second"));
        assert_eq!(
            (
                view.project.allocations["t"].run_no,
                view.project.allocations["t"].attempt_no
            ),
            (2, 2)
        );
        let (lease, record) = allocate(&mut view, run("after-empty"));
        let binding = &view.project.bindings["after-empty"];
        assert_eq!(
            (
                binding.run_no,
                binding.attempt_no,
                lease.epoch,
                record.position
            ),
            (3, Some(3), 3, 4)
        );
    }

    #[test]
    fn claimed_run_bootstrap_seeds_the_counters_from_the_largest_imported_values() {
        for (retained, expected) in [(false, (5, 6)), (true, (11, 13))] {
            let mut view = imported();
            if retained {
                view.project.allocations.insert(
                    "t".into(),
                    AllocationCounters {
                        run_no: 10,
                        attempt_no: 12,
                    },
                );
            }
            let (lease, record) = allocate(&mut view, run("next"));
            let binding = &view.project.bindings["next"];
            assert_eq!(
                (binding.run_no, binding.attempt_no),
                (expected.0, Some(expected.1))
            );
            assert_eq!(lease.epoch, 5);
            assert_eq!(record.entity, Entity::Run(Box::new(run("next"))));
            let uncounted = &view.project.bindings["imported-3"];
            assert_eq!((uncounted.counted, uncounted.attempt_no), (false, None));
        }
    }

    #[test]
    fn claimed_run_an_exhausted_counter_restores_everything() {
        for run_counter in [true, false] {
            let mut view = view();
            let marks = AllocationCounters {
                run_no: if run_counter { i64::MAX as u64 } else { 0 },
                attempt_no: if run_counter { 0 } else { i64::MAX as u64 },
            };
            view.project.allocations.insert("t".into(), marks.clone());
            view.create(Entity::Run(Box::new(run("duplicate"))))
                .unwrap();
            let original = view.project.rows.clone();
            assert!(matches!(
                view.allocate_claimed_run(run("duplicate"), 0),
                Err(StoreError::AlreadyExists { .. })
            ));
            assert!(matches!(
                view.allocate_claimed_run(run("refused"), 0),
                Err(StoreError::CounterExhausted)
            ));
            assert_eq!(view.project.rows, original);
            assert!(view.project.bindings.is_empty());
            assert!(view.get_lease("t").unwrap().is_none());
            assert_eq!(
                (
                    view.project.allocations["t"].run_no,
                    view.project.allocations["t"].attempt_no
                ),
                (marks.run_no, marks.attempt_no)
            );
            view.project.allocations.clear();
            let (lease, record) = allocate(&mut view, run("next"));
            assert_eq!((lease.epoch, record.position), (1, 2));
        }
    }

    #[test]
    fn claimed_run_damaged_allocation_state_is_refused_and_never_repaired() {
        for damage in 0..11 {
            let mut view = imported();
            match damage {
                0 => {
                    view.project.allocations.clear();
                }
                1 => view.project.allocations.get_mut("t").unwrap().run_no = 3,
                2 => view.project.allocations.get_mut("t").unwrap().attempt_no = 4,
                3 => view.project.bindings.get_mut("imported-1").unwrap().agent = "other".into(),
                4 => {
                    view.project
                        .rows
                        .remove(&(EntityKind::Run, "imported-1".into()));
                }
                5 => view.project.bindings.get_mut("imported-2").unwrap().run_no = 1,
                6 => view.project.bindings.get_mut("imported-2").unwrap().epoch = 1,
                7 => {
                    view.project
                        .bindings
                        .get_mut("imported-2")
                        .unwrap()
                        .attempt_no = Some(1)
                }
                8 => view.project.bindings.get_mut("imported-2").unwrap().counted = false,
                9 => view.project.allocations.get_mut("t").unwrap().run_no = u64::MAX,
                _ => view.project.bindings.get_mut("imported-4").unwrap().epoch = 10,
            }
            let before: Vec<_> = view
                .project
                .allocations
                .iter()
                .map(|(task, m)| (task.clone(), m.run_no, m.attempt_no))
                .collect();
            let rows = view.project.rows.clone();
            assert!(
                matches!(
                    view.allocate_claimed_run(run("refused"), 0),
                    Err(StoreError::Backend(_))
                ),
                "damage {damage}"
            );
            assert_eq!(view.project.rows, rows);
            let after: Vec<_> = view
                .project
                .allocations
                .iter()
                .map(|(task, m)| (task.clone(), m.run_no, m.attempt_no))
                .collect();
            assert_eq!(before, after);
            assert!(view.get_lease("t").unwrap().is_none());
            if damage == 10 {
                assert_eq!(view.project.bindings["imported-4"].epoch, 10);
                view.project.bindings.get_mut("imported-4").unwrap().epoch = 4;
                let (lease, record) = allocate(&mut view, run("after-damage"));
                assert_eq!((lease.epoch, record.position), (5, 5));
            }
        }
    }
}

#[cfg(test)]
#[path = "fake/finish_tests.rs"]
mod finish_tests;

#[cfg(test)]
mod daemon_tests {
    use super::*;

    struct Unasked;
    #[async_trait]
    impl CommitEvidence for Unasked {
        async fn committed(&self, _: &dyn ReadSnapshot) -> Result<bool> {
            panic!("known outcomes never ask evidence")
        }
    }

    #[tokio::test]
    async fn daemon_owned_known_outcomes_commit_or_discard_one_callback() {
        let storage = FakeStorage::default();
        let caller = Caller {
            project: "p".into(),
            principal: Principal::Owner {
                identity: "test".into(),
            },
        };
        let entity = || {
            Entity::Config(ConfigEntry {
                key: "daemon".into(),
                value: "value".into(),
            })
        };
        storage
            .write_daemon_owned(
                caller.clone(),
                Lane::Entities,
                Box::new(move |unit| unit.create(entity()).map(|_| ())),
                Arc::new(Unasked),
            )
            .await
            .unwrap();
        assert!(
            storage
                .read(caller.clone())
                .await
                .unwrap()
                .get(EntityKind::Config, "daemon")
                .await
                .unwrap()
                .is_some()
        );
        let error = storage
            .write_daemon_owned(
                caller.clone(),
                Lane::Entities,
                Box::new(|unit| {
                    unit.delete(EntityKind::Config, "daemon", Revision::ONE)?;
                    Err(StoreError::InvalidFinish("refuse".into()))
                }),
                Arc::new(Unasked),
            )
            .await
            .unwrap_err();
        assert!(matches!(error, StoreError::InvalidFinish(s) if s == "refuse"));
        assert!(
            storage
                .read(caller)
                .await
                .unwrap()
                .get(EntityKind::Config, "daemon")
                .await
                .unwrap()
                .is_some()
        );
    }
}
