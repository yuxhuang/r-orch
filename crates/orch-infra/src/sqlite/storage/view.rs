mod attachment;
mod run_selection;
pub use attachment::{AttachmentDamage, AttachmentRead};

use super::super::{
    agent_team_run::team_charge::{REPLY_BYTES, REPLY_WORKSPACE, reserve},
    cctg,
    entity_router::{EntityRead, EntityWrite, Family, Payload},
    events::{self, array},
    expiry, leases, task_page,
    task_sql::TaskSql,
};
use super::*;
use orch_core::store::expiry::{ExpiryJob, ExpiryStepKind};
use rusqlite::Transaction;
use std::ops::ControlFlow;
use tokio::sync::OwnedSemaphorePermit;
use tokio_util::sync::CancellationToken;

fn family(kind: EntityKind) -> Option<Family> {
    Some(match kind {
        EntityKind::Task => Family::Task,
        EntityKind::Agent => Family::Agent,
        EntityKind::Team => Family::Team,
        EntityKind::Run => Family::Run,
        EntityKind::Message => Family::Message,
        EntityKind::Context | EntityKind::Config | EntityKind::Template | EntityKind::Goal => {
            return None;
        }
    })
}
fn native_family(kind: EntityKind) -> cctg::Family {
    match kind {
        EntityKind::Context => cctg::Family::Context,
        EntityKind::Config => cctg::Family::Config,
        EntityKind::Template => cctg::Family::Template,
        EntityKind::Goal => cctg::Family::Goal,
        EntityKind::Task
        | EntityKind::Agent
        | EntityKind::Team
        | EntityKind::Run
        | EntityKind::Message => unreachable!("router kind handled before native dispatch"),
    }
}
enum RoutedEntity {
    Router(Payload),
    Native(Entity),
}
fn route(entity: Entity) -> RoutedEntity {
    RoutedEntity::Router(match entity {
        Entity::Task(v) => Payload::Task(v),
        Entity::Agent(v) => Payload::Agent(v),
        Entity::Team(v) => Payload::Team(v),
        Entity::Run(v) => Payload::Run(v),
        Entity::Message(v) => Payload::Message(v),
        other => return RoutedEntity::Native(other),
    })
}

pub(super) struct ReadView<'a, 'conn> {
    pub(super) router: EntityRead<'a, 'conn>,
    pub(super) tx: &'a Transaction<'conn>,
    pub(super) caller: &'a Caller,
    pub(super) shared: &'a Shared,
}
impl<'a, 'conn> ReadView<'a, 'conn> {
    pub(super) fn new(tx: &'a Transaction<'conn>, caller: &'a Caller, shared: &'a Shared) -> Self {
        Self {
            router: EntityRead::reader(tx, caller, &shared.disk, shared.state.clone()),
            tx,
            caller,
            shared,
        }
    }
    pub(super) fn observed<T>(&self, result: Result<T>) -> Result<T> {
        if let Err(e) = &result {
            self.shared.memory.observe(e);
            self.shared.state.observe(FailureSource::Reader, e);
        }
        result
    }
    pub(super) fn get(&self, kind: EntityKind, id: &str) -> Result<Option<Record>> {
        if let Some(f) = family(kind) {
            self.router.get(f, id)
        } else {
            cctg::NativeSql::new(
                self.tx,
                &self.shared.disk,
                &self.caller.project,
                None,
                self.shared.clock.now_ms(),
            )
            .get(native_family(kind), id)
            .map_err(Into::into)
        }
    }
    pub(super) fn list(&self, f: &Filter, p: &PageRequest) -> Result<Page<Record>> {
        if matches!(f, Filter::Tasks { .. }) {
            self.router
                .task_page(&self.shared.task_cursors, self.shared.clock.now_ms(), f, p)
        } else {
            page::page(
                self.tx,
                &self.shared.disk,
                &self.caller.project,
                &self.shared.cursors,
                self.shared.clock.now_ms(),
                f,
                p,
            )
        }
    }
}

pub(in crate::sqlite) struct Unit<'a, 'conn> {
    pub(super) router: EntityWrite<'a, 'conn>,
    native: cctg::NativeSql<'a, 'conn>,
    pub(super) tx: &'a Transaction<'conn>,
    pub(super) caller: &'a Caller,
    pub(super) shared: &'a Shared,
    pub(super) now: i64,
    pub(super) restart_issued:
        std::cell::RefCell<Option<orch_core::store::leases::restart::RestartSession>>,
}
impl<'a, 'conn> Unit<'a, 'conn> {
    pub(super) fn new(tx: &'a Transaction<'conn>, caller: &'a Caller, shared: &'a Shared) -> Self {
        let now = shared.clock.now_ms();
        Self {
            router: EntityWrite::new(tx, caller, &shared.disk, shared.state.clone(), now),
            native: cctg::NativeSql::new(
                tx,
                &shared.disk,
                &caller.project,
                Some(&caller.principal),
                now,
            ),
            tx,
            caller,
            shared,
            now,
            restart_issued: Default::default(),
        }
    }
    pub(in crate::sqlite) fn append_encoded_events(
        &mut self,
        run: &str,
        lineage: &str,
        epoch: u64,
        batch: &[super::super::events::encoded::EncodedEvent],
    ) -> store::Result<store::events::AppendResult> {
        port(self.ensure_committable())?;
        let result = self
            .router
            .append_encoded_events(run, lineage, epoch, batch);
        self.observed(result)
    }
    pub(super) fn observed<T>(&self, result: Result<T>) -> store::Result<T> {
        #[cfg(test)]
        let result = match self
            .shared
            .write_observation_probe
            .as_ref()
            .and_then(|probe| probe())
        {
            Some(error) => Err(error),
            None => result,
        };
        if let Err(error) = &result {
            self.shared.memory.observe(error);
            self.shared.state.observe(FailureSource::Writer, error);
        }
        public_result(&self.shared.state, port(result))
    }
    pub(super) fn ensure_committable(&self) -> Result<()> {
        #[cfg(test)]
        if let Some(probe) = &self.shared.completion_probe {
            probe();
        }
        if let Some(error) = self.shared.memory.budget().failure() {
            return Err(error.into());
        }
        self.router.ensure_committable()?;
        self.native.ensure_committable().map_err(Into::into)
    }
}
impl store::UnitOfWork for Unit<'_, '_> {
    fn enqueue_outbound(&mut self, message: orch_domain::Message) -> store::Result<Record> {
        self.create_outbound(message)
    }
    fn outbound_identity(
        &self,
        message: &orch_domain::Message,
    ) -> store::Result<store::outbound::OutboundIdentityMatch> {
        self.read_outbound_identity(message)
    }
    fn caller(&self) -> &Caller {
        self.caller
    }
    fn get(&self, kind: EntityKind, id: &str) -> store::Result<Option<Record>> {
        let result = (|| {
            self.ensure_committable()?;
            if let Some(f) = family(kind) {
                self.router.get(f, id)
            } else {
                self.native.get(native_family(kind), id).map_err(Into::into)
            }
        })();
        self.observed(result)
    }
    fn list(&self, f: &Filter, p: &PageRequest) -> store::Result<Page<Record>> {
        let result = (|| {
            self.ensure_committable()?;
            if matches!(f, Filter::Tasks { .. }) {
                self.router
                    .task_page(&self.shared.task_cursors, self.shared.clock.now_ms(), f, p)
            } else {
                page::page(
                    self.tx,
                    &self.shared.disk,
                    &self.caller.project,
                    &self.shared.cursors,
                    self.shared.clock.now_ms(),
                    f,
                    p,
                )
            }
        })();
        self.observed(result)
    }
    fn create(&mut self, entity: Entity) -> store::Result<Record> {
        let result = self
            .ensure_committable()
            .and_then(|()| match route(entity) {
                RoutedEntity::Router(p) => self.router.create(p),
                RoutedEntity::Native(e) => self.native.create(e).map_err(Into::into),
            });
        self.observed(result)
    }
    fn update(&mut self, entity: Entity, expected: Revision) -> store::Result<Record> {
        let result = self
            .ensure_committable()
            .and_then(|()| match route(entity) {
                RoutedEntity::Router(p) => self.router.update(p, expected),
                RoutedEntity::Native(e) => self.native.update(e, expected).map_err(Into::into),
            });
        self.observed(result)
    }
    fn delete(&mut self, kind: EntityKind, id: &str, expected: Revision) -> store::Result<()> {
        let result = self.ensure_committable().and_then(|()| {
            if let Some(f) = family(kind) {
                self.router.delete(f, id, expected)
            } else {
                self.native
                    .delete(native_family(kind), id, expected)
                    .map_err(Into::into)
            }
        });
        self.observed(result)
    }
    fn move_to_end(
        &mut self,
        kind: EntityKind,
        id: &str,
        expected: Revision,
    ) -> store::Result<Record> {
        let result = self.ensure_committable().and_then(|()| {
            if let Some(f) = family(kind) {
                self.router.move_to_end(f, id, expected)
            } else {
                self.native
                    .move_to_end(native_family(kind), id, expected)
                    .map_err(Into::into)
            }
        });
        self.observed(result)
    }
}

#[async_trait]
impl store::expiry::ExpiryRead for Snapshot {
    async fn read_expiry_job(&self) -> store::Result<Option<ExpiryJob>> {
        self.call(|view| expiry::read_job(view.tx, &view.caller.project))
            .await
    }
}
impl store::expiry::ExpiryWrite for Unit<'_, '_> {
    fn get_expiry_job(&self) -> store::Result<Option<ExpiryJob>> {
        port(self.ensure_committable())?;
        let result = expiry::read_job(self.tx, &self.caller.project);
        self.observed(result)
    }
    /// Only the daemon's own work, under the owner principal, records a step.
    fn record_expiry_step(
        &mut self,
        submission: u64,
        pass_due: Option<i64>,
        step: &ExpiryStepKind,
        next_due: Option<i64>,
        at: i64,
    ) -> store::Result<()> {
        port(self.ensure_committable())?;
        if !matches!(self.caller.principal, store::Principal::Owner { .. }) {
            return Err(StoreError::StaleEpoch);
        }
        let result = expiry::record_step(
            self.tx,
            &self.caller.project,
            submission,
            pass_due,
            step,
            next_due,
            at,
        );
        self.observed(result)
    }
}

/// What the expiry owner needs beside the storage port.
impl SqliteStorage {
    /// The current lineage and the physical expiry row, from one committed snapshot.
    pub(in crate::sqlite) async fn expiry_head(
        &self,
        caller: Caller,
    ) -> store::Result<(String, Option<ExpiryJob>)> {
        self.snapshot(caller)
            .await?
            .call(|view| {
                Ok((
                    leases::lineage(view.tx)?,
                    expiry::read_job(view.tx, &view.caller.project)?,
                ))
            })
            .await
    }
    /// False once the writer has failed or closed. It then commits nothing until restart.
    pub(in crate::sqlite) fn admits_writes(&self) -> bool {
        self.owner.shared.available().is_ok()
    }
    pub(in crate::sqlite) fn clock(&self) -> Arc<dyn Clock> {
        self.owner.shared.clock.clone()
    }
}

/// What stops a long event or attachment read: an expired snapshot, a closing
/// store, or a caller that stopped waiting for it.
struct EventReadWatch<'a> {
    expired: &'a AtomicBool,
    stopping: &'a AtomicBool,
    abandoned: &'a CancellationToken,
}

impl array::Watch for EventReadWatch<'_> {
    fn keep_going(&mut self) -> bool {
        !self.expired.load(Ordering::SeqCst)
            && !self.stopping.load(Ordering::SeqCst)
            && !self.abandoned.is_cancelled()
    }
}

impl SqliteStorage {
    /// Prepare a bounded Team page in one snapshot. The consumer may request a
    /// smaller page to fit its wire envelope. On success the byte permit is
    /// independent of the snapshot, so delivery need not hold a reader.
    ///
    /// The caller must already be authorized for a Team page.
    pub async fn read_team_page_with<T>(
        &self,
        caller: Caller,
        mut request: PageRequest,
        mut prepare: impl FnMut(&Page<Record>) -> ControlFlow<T, usize>,
    ) -> store::Result<(T, OwnedSemaphorePermit)> {
        let snapshot = self.snapshot(caller).await?;
        loop {
            let charge = reserve(&REPLY_BYTES, REPLY_WORKSPACE)?;
            let page = request.clone();
            let charged = snapshot
                .call(move |view| {
                    let mut charge = charge;
                    let found = page::page_charged(
                        view.tx,
                        &view.shared.disk,
                        &view.caller.project,
                        &view.shared.cursors,
                        view.shared.clock.now_ms(),
                        &Filter::Teams,
                        &page,
                        Some(&mut charge),
                    )?;
                    Ok((found, charge))
                })
                .await?;
            let decision = prepare(&charged.0);
            let (page, charge) = charged;
            drop(page);
            match decision {
                ControlFlow::Break(reply) => return Ok((reply, charge)),
                ControlFlow::Continue(limit) if limit > 0 && limit < request.limit => {
                    request.limit = limit;
                }
                ControlFlow::Continue(_) => {
                    return Err(StoreError::InvalidPage(
                        "the Team reply retry must request a smaller positive page".into(),
                    ));
                }
            }
        }
    }
}

/// The one read the inactive protocol 3 event replies use.
impl SqliteStorage {
    /// The events of `run` in the caller's project, all of them or the `last`
    /// ones, oldest first, as the JSON array of a reply. One snapshot serves the
    /// selection, the admission and every payload. A run without stored events,
    /// or one that does not exist, is `[]`.
    ///
    /// `None` where the stored rows or the encoded array pass `max_bytes`. The
    /// first is known before any payload is read. This checks no authority: the
    /// dispatcher has to have done that.
    pub async fn read_event_array(
        &self,
        caller: Caller,
        run: &str,
        last: Option<u32>,
        max_bytes: usize,
    ) -> store::Result<Option<Vec<u8>>> {
        self.snapshot(caller)
            .await?
            .event_array(run, last, max_bytes)
            .await
    }
}

impl Snapshot {
    async fn event_array(
        &self,
        run: &str,
        last: Option<u32>,
        max_bytes: usize,
    ) -> store::Result<Option<Vec<u8>>> {
        let run = run.to_owned();
        let abandoned = CancellationToken::new();
        let _abandon_on_drop = abandoned.clone().drop_guard();
        let expired = self.expired.clone();
        self.call(move |view| {
            let mut watch = EventReadWatch {
                expired: &expired,
                stopping: &view.shared.stopping,
                abandoned: &abandoned,
            };
            let read = array::read(
                view.tx,
                &view.caller.project,
                &run,
                last,
                max_bytes,
                &view.shared.disk,
                &mut watch,
            )
            .map_err(events::execution)?;
            match read {
                array::Array::Json(json) => Ok(Some(json)),
                array::Array::StoredOverBound | array::Array::EncodedOverBound => Ok(None),
                array::Array::Stopped if expired.load(Ordering::SeqCst) => {
                    Err(SqliteError::SnapshotExpired)
                }
                array::Array::Stopped => Err(SqliteError::Store(backend("event read stopped"))),
            }
        })
        .await
    }
}

#[cfg(test)]
mod event_array_tests {
    use super::*;

    #[test]
    fn an_expired_a_closing_and_an_abandoned_read_each_stop() {
        let expired = AtomicBool::new(false);
        let stopping = AtomicBool::new(false);
        let abandoned = CancellationToken::new();
        let going = || {
            array::Watch::keep_going(&mut EventReadWatch {
                expired: &expired,
                stopping: &stopping,
                abandoned: &abandoned,
            })
        };
        assert!(going());
        for flag in [&expired, &stopping] {
            flag.store(true, Ordering::SeqCst);
            assert!(!going());
            flag.store(false, Ordering::SeqCst);
        }
        drop(abandoned.clone().drop_guard());
        assert!(!going());
    }

    fn caller() -> Caller {
        Caller {
            project: "p".into(),
            principal: store::Principal::Owner {
                identity: "synthetic".into(),
            },
        }
    }

    #[tokio::test]
    async fn neither_bound_gives_an_array() {
        let (_temp, data) = crate::sqlite::test_data();
        let data = Arc::new(data);
        let storage = SqliteStorage::open(data.clone(), StorageOptions::default()).unwrap();
        // Two bytes shorter as stored than as sent, which no writer of events
        // makes: `1e2` is sent as `100.0`.
        let row = r#"{"timestamp":"","type":"agent_output","data":1e2}"#;
        crate::sqlite::open_connection(
            &data,
            crate::sqlite::ConnectionRole::Writer,
            crate::sqlite::Synchronous::Normal,
        )
        .unwrap()
        .execute(
            "INSERT INTO run_events(project_id,run_id,seq,at,type,payload)
             VALUES ('p','run',1,0,'agent_output',?1)",
            [row],
        )
        .unwrap();
        // The stored row and two brackets are over the first bound and at the
        // second, which the array passes; the third holds it.
        for (over, expected) in [(1, None), (2, None), (4, Some(row.len() + 4))] {
            let read = storage
                .read_event_array(caller(), "run", None, row.len() + over)
                .await
                .unwrap();
            assert_eq!(read.map(|json| json.len()), expected, "{over}");
        }
        // Not even the empty array of a tail of none fits in one byte.
        let read = storage.read_event_array(caller(), "run", Some(0), 1).await;
        assert_eq!(read.unwrap(), None);
        storage.close().await.unwrap();
    }

    #[tokio::test]
    async fn an_expired_snapshot_is_an_error_and_not_an_empty_run() {
        let (_temp, data) = crate::sqlite::test_data();
        let storage = SqliteStorage::open(Arc::new(data), StorageOptions::default()).unwrap();
        let snapshot = storage.snapshot(caller()).await.unwrap();
        let empty = snapshot.event_array("run", None, 64).await.unwrap();
        assert_eq!(empty, Some(b"[]".to_vec()));
        snapshot.expired.store(true, Ordering::SeqCst);
        let error = snapshot.event_array("run", None, 64).await.unwrap_err();
        assert!(error.to_string().contains("snapshot_expired"), "{error}");
        drop(snapshot);
        storage.close().await.unwrap();
    }
}

/// Database-wide facts for `orch db status` (R72), as one snapshot observes them.
#[allow(dead_code, reason = "private facts await T22 status wiring")]
#[derive(Debug, PartialEq, Eq)]
pub(super) struct DatabaseFacts {
    /// The persisted number of the last applied migration (R21).
    pub(super) schema_version: u32,
    /// The journal mode, as SQLite names it.
    pub(super) journal_mode: String,
}

impl ReadView<'_, '_> {
    /// Query the schema version and journal mode. Neither is set or assumed.
    pub(super) fn database_facts(&self) -> Result<DatabaseFacts> {
        Ok(DatabaseFacts {
            schema_version: self
                .tx
                .pragma_query_value(None, "user_version", |r| r.get(0))?,
            journal_mode: self
                .tx
                .pragma_query_value(None, "journal_mode", |r| r.get(0))?,
        })
    }

    /// Count Task headers without loading details or walking a page.
    pub(super) fn task_count(&self) -> Result<u64> {
        let project = &self.caller.project;
        TaskSql {
            tx: self.tx,
            project,
            state: self.shared.state.clone(),
            source: FailureSource::Reader,
            disk: &self.shared.disk,
        }
        .ensure_visible()?;
        Ok(task_page::count_project(self.tx, project)?)
    }
}

impl Snapshot {
    /// [`ReadView::database_facts`] as one call on this snapshot.
    #[cfg(test)]
    pub(super) async fn database_facts(&self) -> store::Result<DatabaseFacts> {
        self.call(|view| view.database_facts()).await
    }

    /// [`ReadView::task_count`] as one call on this snapshot.
    #[cfg(test)]
    pub(super) async fn task_count(&self) -> store::Result<u64> {
        self.call(|view| view.task_count()).await
    }
}

#[async_trait]
impl ReadSnapshot for Snapshot {
    async fn outbound_identity(
        &self,
        message: &orch_domain::Message,
    ) -> store::Result<store::outbound::OutboundIdentityMatch> {
        let message = message.clone();
        self.call(move |view| view.outbound_identity(&message))
            .await
    }
    fn caller(&self) -> &Caller {
        &self.caller
    }
    async fn get(&self, kind: EntityKind, id: &str) -> store::Result<Option<Record>> {
        let id = id.to_owned();
        self.call(move |view| view.get(kind, &id)).await
    }
    async fn list(&self, f: &Filter, p: &PageRequest) -> store::Result<Page<Record>> {
        let f = f.clone();
        let p = p.clone();
        self.call(move |view| view.list(&f, &p)).await
    }
}
