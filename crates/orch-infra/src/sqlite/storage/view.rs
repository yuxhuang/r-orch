mod attachment;
mod run_selection;
pub use attachment::{AttachmentDamage, AttachmentRead};

use super::super::{
    agent_team_run::team_charge::{REPLY_BYTES, REPLY_WORKSPACE, reserve},
    cctg,
    entity_router::{EntityRead, EntityWrite, Family, Payload},
    events::{self, array},
    expiry, leases,
    retry_message::message::MessageReader,
    task_page,
    task_sql::TaskSql,
};
use super::*;
#[cfg(any(test, feature = "test-support"))]
use crate::sqlite::test_support::ExpiryScan;
use orch_core::store::expiry::{
    ExpiryJob, ExpiryStepKind, RowExpiryCursor, RowExpiryFamily, RowExpiryPage,
};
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

/// One native page of `family` in the view's project.
fn native_expiry_page(
    view: &ReadView<'_, '_>,
    family: RowExpiryFamily,
    after: Option<&RowExpiryCursor>,
    limit: usize,
) -> Result<RowExpiryPage> {
    match family {
        RowExpiryFamily::Context => cctg::NativeSql::new(
            view.tx,
            &view.shared.disk,
            &view.caller.project,
            None,
            view.shared.clock.now_ms(),
        )
        .expiry_page(after, limit)
        .map_err(Into::into),
        RowExpiryFamily::Message => {
            MessageReader::new(view.tx, &view.caller.project, &view.shared.disk)
                .expiry_page(after, limit)
        }
    }
}

/// The place of the last row of `family` in the view's project.
fn native_expiry_anchor(
    view: &ReadView<'_, '_>,
    family: RowExpiryFamily,
) -> Result<Option<RowExpiryCursor>> {
    match family {
        RowExpiryFamily::Context => cctg::NativeSql::new(
            view.tx,
            &view.shared.disk,
            &view.caller.project,
            None,
            view.shared.clock.now_ms(),
        )
        .expiry_anchor()
        .map_err(Into::into),
        RowExpiryFamily::Message => {
            MessageReader::new(view.tx, &view.caller.project, &view.shared.disk).expiry_anchor()
        }
    }
}

/// `(locators, hydrations)` of this thread's native pages of `family` since the
/// last call.
#[cfg(any(test, feature = "test-support"))]
fn expiry_marks(family: RowExpiryFamily) -> (usize, usize) {
    match family {
        RowExpiryFamily::Context => cctg::expiry_probe::take(),
        RowExpiryFamily::Message => crate::sqlite::retry_message::message::expiry_probe::take(),
    }
}

#[async_trait]
impl store::expiry::RowExpiryStore for SqliteStorage {
    async fn read_expiry_page(
        &self,
        caller: Caller,
        family: RowExpiryFamily,
        after: Option<&RowExpiryCursor>,
        limit: usize,
    ) -> store::Result<RowExpiryPage> {
        if !(1..=100).contains(&limit) {
            return Err(StoreError::InvalidPage(
                "expiry limit must be 1..=100".into(),
            ));
        }
        if after.is_some_and(|cursor| {
            cursor.project != caller.project
                || cursor.family != family
                || !matches!(cursor.form, 0 | 1)
        }) {
            return Err(StoreError::InvalidCursor);
        }
        let after = after.cloned();
        #[cfg(any(test, feature = "test-support"))]
        let observer = self.expiry_observer();
        let page = move |view: &ReadView<'_, '_>| {
            // Whatever an earlier page left on this thread is not this one's.
            #[cfg(any(test, feature = "test-support"))]
            let _ = expiry_marks(family);
            let page = native_expiry_page(view, family, after.as_ref(), limit);
            // Taken for a failed page too, which says how far it went.
            #[cfg(any(test, feature = "test-support"))]
            if let Some(observer) = observer {
                let (locators, hydrations) = expiry_marks(family);
                observer(ExpiryScan {
                    project: view.caller.project.clone(),
                    family,
                    resumed: after.is_some(),
                    locators,
                    hydrations,
                    failed: page.is_err(),
                });
            }
            page
        };
        self.read_settled(caller, page).await
    }

    async fn read_expiry_anchor(
        &self,
        caller: Caller,
        family: RowExpiryFamily,
    ) -> store::Result<Option<RowExpiryCursor>> {
        self.read_settled(caller, move |view| native_expiry_anchor(view, family))
            .await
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
        request: PageRequest,
        prepare: impl FnMut(&Page<Record>) -> ControlFlow<T, usize>,
    ) -> store::Result<(T, OwnedSemaphorePermit)> {
        self.read_team_page_at_pin(caller, request, std::future::ready(Ok(())), prepare)
            .await
    }

    /// Like [Self::read_team_page_with], with a handoff before the first scan.
    pub async fn read_team_page_at_pin<T>(
        &self,
        caller: Caller,
        mut request: PageRequest,
        after_pin: impl std::future::Future<Output = store::Result<()>>,
        mut prepare: impl FnMut(&Page<Record>) -> ControlFlow<T, usize>,
    ) -> store::Result<(T, OwnedSemaphorePermit)> {
        let snapshot = self.snapshot_then(caller, after_pin).await?;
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
        self.read_event_array_at_pin(caller, run, last, max_bytes, std::future::ready(Ok(())))
            .await
    }

    /// Like [Self::read_event_array], with a handoff before event selection.
    pub async fn read_event_array_at_pin(
        &self,
        caller: Caller,
        run: &str,
        last: Option<u32>,
        max_bytes: usize,
        after_pin: impl std::future::Future<Output = store::Result<()>>,
    ) -> store::Result<Option<Vec<u8>>> {
        self.snapshot_then(caller, after_pin)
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

#[cfg(test)]
mod row_expiry_tests {
    use super::super::tests::without_admission_expiry;
    use super::*;
    use orch_core::storage::ContextEntry;
    use orch_core::store::expiry::RowExpiryStore;
    use orch_core::store::{Lane, Principal, Storage, StorageExt};
    use orch_domain::{Message, MessageChannel, MessageStatus};
    use rusqlite::hooks::{AuthAction, AuthContext, Authorization, TransactionOperation};
    use rusqlite::trace::{TraceEvent, TraceEventCodes};
    use std::future::Future;
    use std::pin::pin;
    use std::sync::{Mutex, mpsc};

    const FAMILIES: [RowExpiryFamily; 2] = [RowExpiryFamily::Context, RowExpiryFamily::Message];
    const PROJECT: &str = "expiry-target";
    /// A bound for what should happen at once. No test waits it out when it passes.
    const LIMIT: Duration = Duration::from_secs(10);

    const LEGACY_EXPIRY: &str = "2000-not-a-date";
    const LEGACY_DELIVERY: &str = "2026-01-02T00:00:00+01:00";

    fn caller(project: &str) -> Caller {
        Caller {
            project: project.into(),
            principal: Principal::Owner {
                identity: "synthetic-owner".into(),
            },
        }
    }

    fn entities(id: &str, expired: bool) -> [Entity; 2] {
        let expires_at = expired.then(|| LEGACY_EXPIRY.to_owned());
        [
            Entity::Context(ContextEntry {
                key: id.into(),
                value: "synthetic".into(),
                created_at: "2026-01-01T00:00:00Z".into(),
                updated_at: "2026-01-01T00:00:00Z".into(),
                ttl_ms: None,
                expires_at: expires_at.clone(),
            }),
            Entity::Message(Box::new(Message {
                id: id.into(),
                channel: MessageChannel::Direct,
                from_agent_id: "synthetic-sender".into(),
                to_agent_id: Some("synthetic-recipient".into()),
                subject: "synthetic".into(),
                body: "synthetic".into(),
                created_at: "2026-01-01T00:00:00Z".into(),
                expires_at,
                status: MessageStatus::Pending,
                delivered_at: expired.then(|| LEGACY_DELIVERY.to_owned()),
                team_id: None,
                reply_to: None,
            })),
        ]
    }

    fn ids(page: &RowExpiryPage) -> Vec<&str> {
        page.rows.iter().map(|row| row.entity.id()).collect()
    }

    fn expiry_text(entity: &Entity) -> Option<&str> {
        match entity {
            Entity::Context(entry) => entry.expires_at.as_deref(),
            Entity::Message(message) => message.expires_at.as_deref(),
            _ => panic!("row expiry returned another family"),
        }
    }

    async fn page(
        storage: &SqliteStorage,
        project: &str,
        family: RowExpiryFamily,
        after: Option<&RowExpiryCursor>,
        limit: usize,
    ) -> store::Result<RowExpiryPage> {
        storage
            .read_expiry_page(caller(project), family, after, limit)
            .await
    }

    /// New storage in a folder made for one test, with one reader so that a test
    /// can hold it, and with no clock on admission.
    fn one_reader(
        setup: impl Fn(&mut rusqlite::Connection) + Send + 'static,
    ) -> (tempfile::TempDir, SqliteStorage) {
        let (temp, data) = crate::sqlite::test_data();
        let storage = SqliteStorage::open(
            Arc::new(data),
            StorageOptions {
                read_connections: 1,
                reader_setup: Some(Box::new(setup)),
                ..without_admission_expiry()
            },
        )
        .expect("open isolated SQLite storage");
        (temp, storage)
    }

    fn entity(family: RowExpiryFamily, id: &str, text: &str) -> Entity {
        let [context, message] = entities(id, false);
        match family {
            RowExpiryFamily::Context => {
                let Entity::Context(mut entry) = context else {
                    panic!("a context entry");
                };
                entry.value = text.into();
                Entity::Context(entry)
            }
            RowExpiryFamily::Message => {
                let Entity::Message(mut mail) = message else {
                    panic!("a message");
                };
                mail.body = text.into();
                Entity::Message(mail)
            }
        }
    }

    async fn seed(storage: &SqliteStorage, rows: Vec<Entity>) {
        storage
            .transaction(caller(PROJECT), Lane::Entities, move |unit| {
                for row in rows {
                    unit.create(row)?;
                }
                Ok(())
            })
            .await
            .expect("seed the invented rows");
    }

    async fn two_rows(storage: &SqliteStorage, family: RowExpiryFamily) {
        let rows = ["r0", "r1"].map(|id| entity(family, id, "synthetic"));
        seed(storage, rows.to_vec()).await;
    }

    type Scans = Arc<Mutex<Vec<ExpiryScan>>>;

    fn observe(storage: &SqliteStorage) -> Scans {
        let scans = Scans::default();
        let seen = scans.clone();
        storage.observe_expiry_pages(move |scan| {
            seen.lock().expect("the recorded scans").push(scan);
        });
        scans
    }

    fn taken(scans: &Scans) -> Vec<ExpiryScan> {
        std::mem::take(&mut *scans.lock().expect("the recorded scans"))
    }

    fn first_page(family: RowExpiryFamily, locators: usize, hydrations: usize) -> ExpiryScan {
        ExpiryScan {
            project: PROJECT.into(),
            family,
            resumed: false,
            locators,
            hydrations,
            failed: false,
        }
    }

    async fn bounded<T>(what: &str, work: impl Future<Output = T>) -> T {
        tokio::time::timeout(LIMIT, work)
            .await
            .unwrap_or_else(|_| panic!("never: {what}"))
    }

    /// A first page asked for again while the reader's one-place queue still
    /// holds a request that nobody waits for.
    async fn following_page(storage: &SqliteStorage, family: RowExpiryFamily) -> RowExpiryPage {
        bounded("the following page", async {
            loop {
                match page(storage, PROJECT, family, None, 100).await {
                    Ok(rows) => return rows,
                    Err(error) => assert!(error.to_string().contains("overloaded"), "{error}"),
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
    }

    async fn anchor(
        storage: &SqliteStorage,
        project: &str,
        family: RowExpiryFamily,
    ) -> store::Result<Option<RowExpiryCursor>> {
        storage.read_expiry_anchor(caller(project), family).await
    }

    #[tokio::test]
    async fn an_anchor_is_the_last_row_of_the_walk_in_its_own_project() {
        for family in FAMILIES {
            let (_temp, storage) = one_reader(|_| {});
            assert!(
                anchor(&storage, PROJECT, family)
                    .await
                    .expect("an empty family")
                    .is_none()
            );
            // Another project's rows, which sort behind every short id here.
            let other = entity(family, "zzz", "synthetic");
            storage
                .transaction(caller("expiry-other"), Lane::Entities, move |unit| {
                    unit.create(other).map(drop)
                })
                .await
                .expect("seed the other project");
            assert!(
                anchor(&storage, PROJECT, family)
                    .await
                    .expect("still empty here")
                    .is_none()
            );

            // Decoded ids would put both long ones ahead of "r1".
            let long = ["a", "b"].map(|first| format!("{first}{}", "x".repeat(65_536)));
            seed(
                &storage,
                ["r1", "r0"]
                    .into_iter()
                    .chain(long.iter().map(String::as_str))
                    .map(|id| entity(family, id, "synthetic"))
                    .collect(),
            )
            .await;
            let mut walked = Vec::new();
            let mut after = None;
            loop {
                let rows = page(&storage, PROJECT, family, after.as_ref(), 1)
                    .await
                    .expect("one row of the walk");
                walked.extend(rows.rows.iter().map(|row| row.entity.id().to_owned()));
                let Some(next) = rows.next else { break };
                after = Some(next);
            }
            assert_eq!(walked[..2], ["r0", "r1"], "{family:?}");

            let last = anchor(&storage, PROJECT, family)
                .await
                .expect("a read")
                .expect("an anchor");
            let at = after.expect("the place of the last row");
            assert_eq!(last.project, PROJECT);
            assert_eq!(last.family, family);
            assert_eq!((last.form, &last.key), (at.form, &at.key), "{family:?}");
            assert_eq!(last.form, 1);
            assert_eq!(
                last.key,
                crate::blob::BlobHash::of(walked[3].as_bytes()).to_string()
            );
            storage.close().await.expect("close isolated storage");
        }
    }

    #[tokio::test]
    async fn an_anchor_whose_read_cannot_be_shown_to_end_is_an_error() {
        for family in FAMILIES {
            let (_temp, storage) = one_reader(|connection| {
                connection
                    .authorizer(Some(|context: AuthContext<'_>| match context.action {
                        AuthAction::Transaction { operation }
                            if !matches!(
                                operation,
                                TransactionOperation::Begin | TransactionOperation::Rollback
                            ) =>
                        {
                            Authorization::Deny
                        }
                        _ => Authorization::Allow,
                    }))
                    .expect("refuse the reader's COMMIT");
            });
            // An empty family: the failure must not read as that.
            assert!(
                matches!(
                    anchor(&storage, PROJECT, family).await,
                    Err(StoreError::Backend(_))
                ),
                "{family:?}"
            );
            storage.close().await.expect("close isolated storage");
        }
    }

    #[tokio::test]
    async fn a_page_answers_only_after_its_transaction_has_ended() {
        for family in FAMILIES {
            let (started, at_commit) = tokio::sync::oneshot::channel();
            let (release, released) = mpsc::channel::<()>();
            let held = Arc::new(Mutex::new(Some((started, released))));
            let (_temp, storage) = one_reader(move |connection| {
                let held = held.clone();
                connection
                    .trace_v2(
                        TraceEventCodes::SQLITE_TRACE_STMT,
                        Some(move |event: TraceEvent<'_>| {
                            if let TraceEvent::Stmt(_, "COMMIT") = event
                                && let Some((started, released)) =
                                    held.lock().expect("the gate").take()
                            {
                                let _ = started.send(());
                                // A dropped sender releases it too.
                                let _ = released.recv_timeout(LIMIT);
                            }
                        }),
                    )
                    .expect("trace the reader");
            });
            two_rows(&storage, family).await;
            let scans = observe(&storage);

            let reader = storage.clone();
            let mut answer =
                tokio::spawn(async move { page(&reader, PROJECT, family, None, 100).await });
            bounded("the read's COMMIT", at_commit)
                .await
                .expect("the read is committing");
            // The native page has returned, and its transaction is still open.
            assert_eq!(taken(&scans), [first_page(family, 2, 2)]);
            assert!(
                tokio::time::timeout(Duration::from_millis(300), &mut answer)
                    .await
                    .is_err(),
                "{family:?} answered before its transaction ended"
            );
            release.send(()).expect("a held COMMIT");
            let rows = bounded("the page", answer)
                .await
                .expect("the page task")
                .expect("the page");
            assert_eq!(ids(&rows), ["r0", "r1"]);
            storage.close().await.expect("close isolated storage");
        }
    }

    #[tokio::test]
    async fn a_page_is_one_queue_transfer() {
        for family in FAMILIES {
            let (_temp, storage) = one_reader(|_| {});
            two_rows(&storage, family).await;
            let (seen, mut scans) = tokio::sync::mpsc::unbounded_channel();
            storage.observe_expiry_pages(move |scan| {
                let _ = seen.send(scan);
            });
            let holder = storage.read(caller(PROJECT)).await.expect("the reader");

            let mut answer = pin!(page(&storage, PROJECT, family, None, 100));
            assert!(futures::poll!(&mut answer).is_pending());
            drop(holder);
            // Not polled again: the one transfer carries the whole page.
            assert_eq!(
                bounded("the page's scan", scans.recv()).await,
                Some(first_page(family, 2, 2))
            );
            let rows = answer.await.expect("the page");
            assert_eq!(ids(&rows), ["r0", "r1"]);
            storage.close().await.expect("close isolated storage");
        }
    }

    #[tokio::test]
    async fn a_dropped_waiter_leaves_no_open_read() {
        for family in FAMILIES {
            let (_temp, storage) = one_reader(|_| {});
            two_rows(&storage, family).await;
            let scans = observe(&storage);

            // Dropped before a worker takes it: it is never read.
            let holder = storage.read(caller(PROJECT)).await.expect("the reader");
            let mut waiter = Box::pin(page(&storage, PROJECT, family, None, 100));
            assert!(futures::poll!(&mut waiter).is_pending());
            drop(waiter);
            drop(holder);
            following_page(&storage, family).await;
            assert_eq!(taken(&scans), [first_page(family, 2, 2)]);

            // Dropped while its page is held: it runs to its end.
            let (entered, mut at_scan) = tokio::sync::mpsc::unbounded_channel();
            let (release, released) = mpsc::channel::<()>();
            let released = Mutex::new(released);
            let record = scans.clone();
            storage.observe_expiry_pages(move |scan| {
                record.lock().expect("the recorded scans").push(scan);
                let _ = entered.send(());
                let _ = released.lock().expect("the gate").recv_timeout(LIMIT);
            });
            let reader = storage.clone();
            let waiter =
                tokio::spawn(async move { page(&reader, PROJECT, family, None, 100).await });
            bounded("the held page", at_scan.recv()).await;
            waiter.abort();
            assert!(waiter.await.is_err_and(|error| error.is_cancelled()));
            drop(release);
            following_page(&storage, family).await;
            assert_eq!(
                taken(&scans),
                [first_page(family, 2, 2), first_page(family, 2, 2)]
            );
            storage.close().await.expect("close isolated storage");
        }
    }

    #[tokio::test]
    async fn a_page_whose_end_cannot_be_shown_is_an_error() {
        for family in FAMILIES {
            // SQLite's authorizer names COMMIT neither BEGIN nor ROLLBACK.
            let (_temp, storage) = one_reader(|connection| {
                connection
                    .authorizer(Some(|context: AuthContext<'_>| match context.action {
                        AuthAction::Transaction { operation }
                            if !matches!(
                                operation,
                                TransactionOperation::Begin | TransactionOperation::Rollback
                            ) =>
                        {
                            Authorization::Deny
                        }
                        _ => Authorization::Allow,
                    }))
                    .expect("refuse the reader's COMMIT");
            });
            two_rows(&storage, family).await;
            let scans = observe(&storage);

            let answer = page(&storage, PROJECT, family, None, 100).await;
            assert_eq!(taken(&scans), [first_page(family, 2, 2)]);
            assert!(
                matches!(answer, Err(StoreError::Backend(_))),
                "{family:?} gave a page whose transaction did not end"
            );
            // The pool opens a new connection, which refuses nothing.
            let rows = page(&storage, PROJECT, family, None, 100)
                .await
                .expect("a following page");
            assert_eq!(ids(&rows), ["r0", "r1"]);
            storage.close().await.expect("close isolated storage");
        }
    }

    #[tokio::test]
    async fn a_failed_page_counts_as_far_as_it_went() {
        for family in FAMILIES {
            let (temp, storage) = one_reader(|_| {});
            let long = "x".repeat(crate::blob::INLINE_TEXT_MAX_BYTES + 1);
            let rows = (0..5)
                .map(|n| {
                    let text = if n == 2 { long.as_str() } else { "synthetic" };
                    entity(family, &format!("r{n}"), text)
                })
                .collect();
            seed(&storage, rows).await;
            let scans = observe(&storage);

            // Move the third row's one object aside, inside the test's folder.
            let hash = crate::blob::BlobHash::of(long.as_bytes()).to_string();
            let object = temp
                .path()
                .join("data/blobs/sha256")
                .join(&hash[0..2])
                .join(&hash[2..4])
                .join(&hash);
            std::fs::rename(&object, temp.path().join("aside")).expect("move the object aside");

            let answer = page(&storage, PROJECT, family, None, 100).await;
            let Err(error) = answer else {
                panic!("{family:?} read a damaged row");
            };
            assert_eq!(
                taken(&scans),
                [ExpiryScan {
                    failed: true,
                    ..first_page(family, 3, 2)
                }]
            );
            let latched = storage.failure_state().ensure_available().is_err();
            assert_eq!(latched, family == RowExpiryFamily::Context, "{family:?}");
            assert_eq!(
                error.to_string().contains("storage_unavailable"),
                latched,
                "{family:?}: {error}"
            );
            storage.close().await.expect("close isolated storage");
        }
    }

    #[tokio::test]
    async fn a_page_queued_when_storage_stops_is_answered_without_a_read() {
        for family in FAMILIES {
            let (_temp, storage) = one_reader(|_| {});
            two_rows(&storage, family).await;
            let scans = observe(&storage);
            let holder = storage.read(caller(PROJECT)).await.expect("the reader");
            let mut answer = pin!(page(&storage, PROJECT, family, None, 100));
            assert!(futures::poll!(&mut answer).is_pending());

            bounded("the close", storage.close())
                .await
                .expect("close isolated storage");
            assert!(matches!(
                bounded("the answer", answer).await,
                Err(StoreError::Backend(_))
            ));
            assert!(taken(&scans).is_empty());
            drop(holder);
        }
    }

    #[tokio::test]
    async fn row_expiry_snapshot_advances_past_live_rows_and_removed_anchors() {
        let (_temp, data) = crate::sqlite::test_data();
        let storage = SqliteStorage::open(Arc::new(data), StorageOptions::default())
            .expect("open isolated SQLite storage");
        let long = "x".repeat(crate::blob::INLINE_TEXT_MAX_BYTES + 1);
        let digest = crate::blob::BlobHash::of(long.as_bytes()).to_string();
        let seed = ["!a", "!b", "!c", "!d", &digest, &long]
            .into_iter()
            .flat_map(|id| entities(id, id == long))
            .collect::<Vec<_>>();
        storage
            .transaction(caller("expiry-target"), Lane::Entities, move |unit| {
                for entity in seed {
                    unit.create(entity)?;
                }
                Ok(())
            })
            .await
            .expect("seed target project");
        storage
            .transaction(caller("expiry-other"), Lane::Entities, |unit| {
                for id in ["!a", "!z"] {
                    for entity in entities(id, true) {
                        unit.create(entity)?;
                    }
                }
                Ok(())
            })
            .await
            .expect("seed second project");

        for (family, other_family) in [
            (RowExpiryFamily::Context, RowExpiryFamily::Message),
            (RowExpiryFamily::Message, RowExpiryFamily::Context),
        ] {
            let first = page(&storage, "expiry-target", family, None, 2)
                .await
                .expect("read first physical page");
            assert_eq!(ids(&first), ["!a", "!b"]);
            assert!(first.rows.iter().all(|r| expiry_text(&r.entity).is_none()));
            let anchor = &first.rows[1];
            let kind = anchor.entity.kind();
            let revision = anchor.revision;
            let after = first.next.expect("advance even after zero expired rows");
            assert!(matches!(
                page(&storage, "expiry-target", other_family, Some(&after), 2).await,
                Err(StoreError::InvalidCursor)
            ));
            for limit in [0, 101] {
                assert!(matches!(
                    page(&storage, "expiry-target", family, None, limit).await,
                    Err(StoreError::InvalidPage(_))
                ));
            }

            storage
                .transaction(caller("expiry-target"), Lane::Entities, move |unit| {
                    unit.delete(kind, "!b", revision)
                })
                .await
                .expect("delete the inline anchor between snapshots");

            let middle = page(&storage, "expiry-target", family, Some(&after), 2)
                .await
                .expect("seek after removed anchor");
            assert_eq!(ids(&middle), ["!c", "!d"]);
            assert!(middle.rows.iter().all(|r| expiry_text(&r.entity).is_none()));
            let after_middle = middle
                .next
                .expect("continue after another page with zero expired rows");
            let last = page(&storage, "expiry-target", family, Some(&after_middle), 2)
                .await
                .expect("reach the digest-backed row");
            assert_eq!(ids(&last), [digest.as_str(), long.as_str()]);
            assert_eq!(expiry_text(&last.rows[0].entity), None);
            assert_eq!(expiry_text(&last.rows[1].entity), Some(LEGACY_EXPIRY));
            if let Entity::Message(message) = &last.rows[1].entity {
                assert_eq!(message.delivered_at.as_deref(), Some(LEGACY_DELIVERY));
                assert_eq!(message.status, MessageStatus::Pending);
            }
            let revision = last.rows[1].revision;
            let after_last = last
                .next
                .expect("full page continues at the digest-backed anchor");

            let remove = long.clone();
            storage
                .transaction(caller("expiry-target"), Lane::Entities, move |unit| {
                    unit.delete(kind, &remove, revision)
                })
                .await
                .expect("delete the digest-backed anchor between snapshots");
            let end = page(&storage, "expiry-target", family, Some(&after_last), 2)
                .await
                .expect("seek after removed digest-backed anchor");
            assert!(end.rows.is_empty() && end.next.is_none());
            let wrap = page(&storage, "expiry-target", family, None, 2)
                .await
                .expect("wrap to earliest physical row");
            assert_eq!(ids(&wrap), ["!a", "!c"]);

            assert!(matches!(
                page(&storage, "expiry-other", family, Some(&after), 2).await,
                Err(StoreError::InvalidCursor)
            ));
            let untouched = page(&storage, "expiry-other", family, None, 3)
                .await
                .expect("read only second project");
            assert_eq!(ids(&untouched), ["!a", "!z"]);
            assert!(
                untouched
                    .rows
                    .iter()
                    .all(|r| expiry_text(&r.entity) == Some(LEGACY_EXPIRY))
            );
            assert!(untouched.next.is_none());
        }
        storage.close().await.expect("close isolated storage");
    }
}
