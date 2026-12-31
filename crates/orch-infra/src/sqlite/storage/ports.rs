//! Explicit port forwarding into the original transaction and caller.
use super::*;
use orch_core::store::attention::*;
#[async_trait]
impl AttentionRead for Snapshot {
    async fn read_attention(&self, id: u64) -> store::Result<Option<Attention>> {
        self.call(move |view| view.router.get_attention(id)).await
    }
    async fn read_attention_page(
        &self,
        filter: AttentionFilter,
        after: Option<&AttentionCursor>,
        limit: usize,
    ) -> store::Result<AttentionPage> {
        let after = after.cloned();
        self.call(move |view| view.router.attention_page(filter, after.as_ref(), limit))
            .await
    }
}
impl AttentionWrite for Unit<'_, '_> {
    fn get_attention(&self, id: u64) -> store::Result<Option<Attention>> {
        port(self.ensure_committable())?;
        let result = self.router.get_attention(id);
        self.observed(result)
    }
    fn attention_page(
        &self,
        filter: AttentionFilter,
        after: Option<&AttentionCursor>,
        limit: usize,
    ) -> store::Result<AttentionPage> {
        port(self.ensure_committable())?;
        let result = self.router.attention_page(filter, after, limit);
        self.observed(result)
    }
    fn open_attention(&mut self, facts: &AttentionFacts, at: i64) -> store::Result<Attention> {
        port(self.ensure_committable())?;
        let result = self.router.open_attention(facts, at);
        self.observed(result)
    }
    fn ack_attention(&mut self, id: u64, expected: Revision, at: i64) -> store::Result<Attention> {
        port(self.ensure_committable())?;
        let result = self.router.ack_attention(id, expected, at);
        self.observed(result)
    }
    fn resolve_attention(
        &mut self,
        id: u64,
        expected: Revision,
        reason: ResolutionReason,
        at: i64,
    ) -> store::Result<Attention> {
        port(self.ensure_committable())?;
        let result = self.router.resolve_attention(id, expected, reason, at);
        self.observed(result)
    }
    fn expire_attention(&mut self, cutoff: i64, limit: usize) -> store::Result<usize> {
        port(self.ensure_committable())?;
        let result = self.router.expire_attention(cutoff, limit);
        self.observed(result)
    }
}
use orch_core::store::events::*;
#[async_trait]
impl EventRead for Snapshot {
    async fn read_events(
        &self,
        run: &str,
        after_seq: u64,
        limit: usize,
    ) -> store::Result<Vec<SequencedEvent>> {
        let run = run.to_owned();
        self.call(move |view| view.router.read_events(&run, after_seq, limit))
            .await
    }
    async fn read_events_tail(
        &self,
        run: &str,
        count: usize,
    ) -> store::Result<Vec<SequencedEvent>> {
        let run = run.to_owned();
        self.call(move |view| view.router.read_events_tail(&run, count))
            .await
    }
    async fn read_event_gaps(&self, run: &str) -> store::Result<Vec<EventGap>> {
        let run = run.to_owned();
        self.call(move |view| view.router.read_event_gaps(&run))
            .await
    }
}
impl EventWrite for Unit<'_, '_> {
    fn append_events(
        &mut self,
        run: &str,
        lineage: &str,
        epoch: u64,
        batch: &[SequencedEvent],
    ) -> store::Result<AppendResult> {
        port(self.ensure_committable())?;
        let result = self.router.append_events(run, lineage, epoch, batch);
        self.observed(result)
    }
    fn record_event_gap(&mut self, run: &str, after_seq: u64, dropped: u64) -> store::Result<()> {
        port(self.ensure_committable())?;
        let result = self.router.record_event_gap(run, after_seq, dropped);
        self.observed(result)
    }
    fn prune_events(&mut self, run: &str, max_rows: usize) -> store::Result<PruneResult> {
        port(self.ensure_committable())?;
        let result = self.router.prune_events(run, max_rows);
        self.observed(result)
    }
}
use orch_core::store::intents::*;
#[async_trait]
impl IntentRead for Snapshot {
    async fn read_intent(&self, id: u64) -> store::Result<Option<Intent>> {
        self.call(move |view| view.router.get_intent(id)).await
    }
    async fn read_pending_intents(&self, after: u64, limit: usize) -> store::Result<Vec<Intent>> {
        self.call(move |view| view.router.list_pending_intents(after, limit))
            .await
    }
}
impl IntentWrite for Unit<'_, '_> {
    fn add_intent(&mut self, payload: &IntentPayload, now_ms: i64) -> store::Result<Intent> {
        port(self.ensure_committable())?;
        let result = self.router.add_intent(payload, now_ms);
        self.observed(result)
    }
    fn finish_intent(&mut self, id: u64, now_ms: i64) -> store::Result<FinishOutcome> {
        port(self.ensure_committable())?;
        let result = self.router.finish_intent(id, now_ms);
        self.observed(result)
    }
    fn delete_finished_intents(&mut self, now_ms: i64, max_rows: usize) -> store::Result<usize> {
        port(self.ensure_committable())?;
        let result = self.router.delete_finished_intents(now_ms, max_rows);
        self.observed(result)
    }
    fn get_intent(&self, id: u64) -> store::Result<Option<Intent>> {
        port(self.ensure_committable())?;
        let result = self.router.get_intent(id);
        self.observed(result)
    }
    fn list_pending_intents(&self, after: u64, limit: usize) -> store::Result<Vec<Intent>> {
        port(self.ensure_committable())?;
        let result = self.router.list_pending_intents(after, limit);
        self.observed(result)
    }
}
use orch_core::store::leases::*;
impl SqliteStorage {
    /// Read the projected execution and its exact rows in one short snapshot.
    /// Drop the snapshot before the caller can settle retained output.
    pub async fn agent_stop_snapshot(
        &self,
        caller: Caller,
        agent: String,
    ) -> store::Result<Option<(Lease, [Option<Record>; 3])>> {
        use super::super::entity_router::Family;

        self.snapshot(caller)
            .await?
            .call(move |view| {
                let lease = view.router.get_agent_lease(&agent)?;
                let conflict = view.router.has_other_unfinished_run(
                    &agent,
                    lease.as_ref().map(|lease| lease.run.as_str()),
                )?;
                if conflict {
                    return Err(StoreError::StaleEpoch.into());
                }
                match lease {
                    Some(lease) => {
                        let records = [
                            view.router.get(Family::Task, &lease.task)?,
                            view.router.get(Family::Run, &lease.run)?,
                            view.router.get(Family::Agent, &agent)?,
                        ];
                        Ok(Some((lease, records)))
                    }
                    None => Ok(None),
                }
            })
            .await
    }
}

#[async_trait]
impl LeaseRead for Snapshot {
    async fn read_peer_reservation(
        &self,
        alias: &str,
        execution_key: &str,
    ) -> store::Result<Option<orch_core::store::leases::restart::PeerReservationRecord>> {
        let alias = alias.to_owned();
        let execution_key = execution_key.to_owned();
        self.call(move |view| {
            view.observed(
                super::super::leases::reservation::lookup(
                    view.tx,
                    view.caller,
                    &alias,
                    &execution_key,
                )
                .map_err(Into::into),
            )
        })
        .await
    }
    async fn read_peer_discovery(
        &self,
    ) -> store::Result<Vec<orch_core::store::leases::restart::PeerDiscovery>> {
        self.call(move |view| {
            let result = super::super::leases::reservation::discovery(view.tx, view.caller)
                .map_err(Into::into);
            view.observed(result)
        })
        .await
    }
    async fn read_lease(&self, task: &str) -> store::Result<Option<Lease>> {
        let task = task.to_owned();
        self.call(move |view| view.router.get_lease(&task)).await
    }
    async fn read_agent_lease(&self, agent: &str) -> store::Result<Option<Lease>> {
        let agent = agent.to_owned();
        self.call(move |view| view.router.get_agent_lease(&agent))
            .await
    }
    async fn read_leases(&self) -> store::Result<Vec<Lease>> {
        self.call(move |view| view.router.list_leases()).await
    }
    async fn read_lease_page(
        &self,
        after: Option<&str>,
        limit: usize,
    ) -> store::Result<Vec<Lease>> {
        let after = after.map(str::to_owned);
        // `call` observes the outcome.
        self.call(move |view| {
            super::super::leases::list_lease_page(view.tx, view.caller, after.as_deref(), limit)
                .map_err(Into::into)
        })
        .await
    }
}
use orch_core::store::leases::restart::{ExecutionIdentity, RestartBinding, RestartSession};
impl LeaseWrite for Unit<'_, '_> {
    fn get_peer_reservation(
        &self,
        alias: &str,
        execution_key: &str,
    ) -> store::Result<Option<orch_core::store::leases::restart::PeerReservationRecord>> {
        port(self.ensure_committable())?;
        self.observed(
            super::super::leases::reservation::lookup(self.tx, self.caller, alias, execution_key)
                .map_err(Into::into),
        )
    }
    fn peer_discovery(
        &self,
    ) -> store::Result<Vec<orch_core::store::leases::restart::PeerDiscovery>> {
        port(self.ensure_committable())?;
        self.observed(
            super::super::leases::reservation::discovery(self.tx, self.caller).map_err(Into::into),
        )
    }
    fn reserve_peer(
        &mut self,
        current: &RestartSession,
        r: &orch_core::store::leases::restart::PeerReservation,
    ) -> store::Result<orch_core::store::leases::restart::ReservationOutcome> {
        super::reservation::reserve(self, current, r)
    }
    fn bind_peer(
        &mut self,
        current: &RestartSession,
        r: &orch_core::store::leases::restart::PeerReservation,
        evidence: &ExecutionIdentity,
    ) -> store::Result<()> {
        super::reservation::bind(self, current, r, evidence)
    }
    fn close_peer(
        &mut self,
        current: &RestartSession,
        r: &orch_core::store::leases::restart::PeerReservation,
        finish: &orch_core::store::finish::RunFinish,
        now: i64,
    ) -> store::Result<orch_core::store::leases::restart::ReservationClose> {
        super::reservation::close(self, current, r, finish, now)
    }

    fn close_peer_terminal(
        &mut self,
        current: &RestartSession,
        r: &orch_core::store::leases::restart::PeerReservation,
        evidence: &ExecutionIdentity,
        proof: &Arc<orch_core::remote::RemoteOutcome>,
        finish: &orch_core::store::finish::RunFinish,
        now: i64,
    ) -> store::Result<orch_core::store::leases::restart::ReservationClose> {
        super::reservation::close_terminal(self, current, r, evidence, proof, finish, now)
    }

    fn begin_restart_session(&mut self) -> store::Result<RestartSession> {
        super::restart::begin(self)
    }
    fn get_restart_session(&self) -> store::Result<Option<RestartSession>> {
        port(self.ensure_committable())?;
        if !matches!(self.caller.principal, store::Principal::Owner { .. }) {
            return Err(StoreError::StaleEpoch);
        }
        self.observed(super::super::leases::restart::current_session(self.tx).map_err(Into::into))
    }
    fn get_restart_binding(&self, task: &str) -> store::Result<Option<RestartBinding>> {
        super::restart::binding(self, task)
    }
    fn reserve_restart_binding(
        &mut self,
        session: &RestartSession,
        lease: &Lease,
        evidence: &ExecutionIdentity,
    ) -> store::Result<()> {
        super::restart::reserve(self, session, lease, evidence)
    }
    fn reattach_restart_binding(
        &mut self,
        prior: &RestartSession,
        current: &RestartSession,
        lease: &Lease,
        evidence: &ExecutionIdentity,
        now_ms: i64,
    ) -> store::Result<Lease> {
        super::restart::reattach(self, prior, current, lease, evidence, now_ms)
    }
    fn renew_restart_binding(
        &mut self,
        current: &RestartSession,
        lease: &Lease,
        evidence: &ExecutionIdentity,
        now_ms: i64,
    ) -> store::Result<Lease> {
        super::restart::renew(self, current, lease, evidence, now_ms)
    }

    fn allocate_claimed_run(
        &mut self,
        run: orch_domain::Run,
        now_ms: i64,
    ) -> store::Result<ClaimedRunOutcome> {
        port(self.ensure_committable())?;
        let result = self.router.allocate_claimed_run(run, now_ms);
        self.observed(result)
    }
    fn claim_lease(&mut self, new: &NewLease, now_ms: i64) -> store::Result<ClaimOutcome> {
        port(self.ensure_committable())?;
        let result = self.router.claim_lease(new, now_ms);
        self.observed(result)
    }
    fn renew_lease(
        &mut self,
        task: &str,
        lineage: &str,
        epoch: u64,
        now_ms: i64,
    ) -> store::Result<Lease> {
        port(self.ensure_committable())?;
        let result = self.router.renew_lease(task, lineage, epoch, now_ms);
        self.observed(result)
    }
    fn release_lease(&mut self, task: &str, lineage: &str, epoch: u64) -> store::Result<Lease> {
        port(self.ensure_committable())?;
        let result = self.router.release_lease(task, lineage, epoch);
        self.observed(result)
    }
    fn get_lease(&self, task: &str) -> store::Result<Option<Lease>> {
        port(self.ensure_committable())?;
        let result = self.router.get_lease(task);
        self.observed(result)
    }
    fn get_agent_lease(&self, agent: &str) -> store::Result<Option<Lease>> {
        port(self.ensure_committable())?;
        let result = self.router.get_agent_lease(agent);
        self.observed(result)
    }
    fn list_leases(&self) -> store::Result<Vec<Lease>> {
        port(self.ensure_committable())?;
        let result = self.router.list_leases();
        self.observed(result)
    }
}
use orch_core::store::request_keys::*;
impl RequestKeyWrite for Unit<'_, '_> {
    fn check_request_key(
        &self,
        scope: &RequestScope,
        op: &str,
        req_sha256: &str,
        now_ms: i64,
    ) -> store::Result<KeyCheck> {
        port(self.ensure_committable())?;
        let result = self.router.check_request_key(scope, op, req_sha256, now_ms);
        self.observed(result)
    }
    fn store_request_key(
        &mut self,
        scope: &RequestScope,
        op: &str,
        req_sha256: &str,
        result: &str,
        now_ms: i64,
    ) -> store::Result<()> {
        port(self.ensure_committable())?;
        let result = self
            .router
            .store_request_key(scope, op, req_sha256, result, now_ms);
        self.observed(result)
    }
    fn delete_expired_request_keys(
        &mut self,
        now_ms: i64,
        max_rows: usize,
    ) -> store::Result<usize> {
        port(self.ensure_committable())?;
        let result = self.router.delete_expired_request_keys(now_ms, max_rows);
        self.observed(result)
    }
}
use orch_core::store::retries::*;
/// One pooled read snapshot with the deadline read a scheduler tick needs. It
/// is no port: [`SqliteStorage::read_tick`] is its only source.
pub struct SqliteTickSnapshot(Snapshot);

impl SqliteTickSnapshot {
    /// The snapshot itself, for every other read of the tick.
    pub fn rows(&self) -> &dyn ReadSnapshot {
        &self.0
    }

    /// One page of this project's retry deadlines from the same committed
    /// state as [`Self::rows`], without reading a diagnostic.
    pub async fn retry_deadlines(
        &self,
        after: Option<&RetryCursor>,
        limit: usize,
    ) -> store::Result<crate::sqlite::RetryDeadlinePage> {
        let after = after.cloned();
        self.0
            .call(move |view| {
                crate::sqlite::retry_message::read_deadlines(
                    view.tx,
                    &view.caller.project,
                    after.as_ref(),
                    limit,
                )
            })
            .await
    }
}

impl SqliteStorage {
    /// [`Storage::read`], keeping the concrete snapshot.
    pub async fn read_tick(&self, caller: Caller) -> store::Result<SqliteTickSnapshot> {
        Ok(SqliteTickSnapshot(self.snapshot(caller).await?))
    }
}

#[async_trait]
impl RetryRead for Snapshot {
    async fn read_retry(&self, task: &str) -> store::Result<Option<Retry>> {
        let task = task.to_owned();
        self.call(move |view| view.router.get_retry(&task)).await
    }
    async fn read_due_retries(&self, now_ms: i64, limit: usize) -> store::Result<Vec<Retry>> {
        self.call(move |view| view.router.due_retries(now_ms, limit))
            .await
    }
    async fn read_retries(
        &self,
        after: Option<&RetryCursor>,
        limit: usize,
    ) -> store::Result<RetryPage> {
        let after = after.cloned();
        self.call(move |view| view.router.list_retries(after.as_ref(), limit))
            .await
    }
}
impl RetryWrite for Unit<'_, '_> {
    fn put_retry(&mut self, retry: &Retry) -> store::Result<()> {
        port(self.ensure_committable())?;
        let result = self.router.put_retry(retry, self.now);
        self.observed(result)
    }
    fn delete_retry(&mut self, task: &str) -> store::Result<bool> {
        port(self.ensure_committable())?;
        let result = self.router.delete_retry(task);
        self.observed(result)
    }
    fn get_retry(&self, task: &str) -> store::Result<Option<Retry>> {
        port(self.ensure_committable())?;
        let result = self.router.get_retry(task);
        self.observed(result)
    }
    fn retry_point(&self, task: &str) -> store::Result<Option<(i64, Option<DiagnosticClass>)>> {
        port(self.ensure_committable())?;
        let result = self.router.retry_point(task);
        self.observed(result)
    }
    fn due_retries(&self, now_ms: i64, limit: usize) -> store::Result<Vec<Retry>> {
        port(self.ensure_committable())?;
        let result = self.router.due_retries(now_ms, limit);
        self.observed(result)
    }
    fn list_retries(&self, after: Option<&RetryCursor>, limit: usize) -> store::Result<RetryPage> {
        port(self.ensure_committable())?;
        let result = self.router.list_retries(after, limit);
        self.observed(result)
    }
}

#[async_trait]
impl orch_core::store::retries::stream::RetryTextRead for Snapshot {
    async fn read_retry_text(
        &self,
        after: Option<&RetryCursor>,
        limit: usize,
        mut sink: Box<dyn orch_core::store::retries::stream::RetryTextSink>,
        cancellation: tokio_util::sync::CancellationToken,
    ) -> orch_core::store::retries::stream::Result<orch_core::store::retries::stream::RetryTextPage>
    {
        use crate::sqlite::retry_message::{BoundedRetryError, bounded_retry_page};
        use orch_core::store::retries::stream::*;
        let cancel = cancellation.child_token();
        let _guard = cancel.clone().drop_guard();
        check_cancel(&cancel)?;
        let admission = self.owner.shared.retry_admission.clone();
        let permit = admission.reserve(
            1024usize
                .checked_add(self.caller.project.len())
                .and_then(|n| n.checked_add(after.map_or(0, |c| c.task.len())))
                .ok_or(RetryStreamError::Resource)?,
        )?;
        let project = copy_text(&self.caller.project)?;
        let after = after
            .map(|c| {
                Ok::<_, RetryStreamError>(RetryCursor {
                    task: copy_text(&c.task)?,
                    due_at: c.due_at,
                })
            })
            .transpose()?;
        let owner = self.owner.clone();
        let worker_cancel = cancel.clone();
        let result = self
            .call(move |view| {
                let _owner = owner;
                let _permit = permit;
                match bounded_retry_page(
                    view.tx,
                    &project,
                    &view.shared.disk,
                    after.as_ref(),
                    limit,
                    &admission,
                    sink.as_mut(),
                    &worker_cancel,
                ) {
                    Ok(page) => Ok(Ok(page)),
                    Err(BoundedRetryError::Public(error)) => Ok(Err(error)),
                    Err(BoundedRetryError::Sql(error)) => Err(error),
                }
            })
            .await
            .map_err(RetryStreamError::Store)?;
        check_cancel(&cancel)?;
        result
    }
}

#[cfg(test)]
mod retry_stream_io_tests {
    use super::*;
    use orch_core::store::retries::stream::Result;
    use orch_core::store::retries::stream::*;
    use orch_core::store::{Lane, Principal, StorageExt};
    use tokio_util::sync::CancellationToken;
    struct Sink {
        fail: bool,
    }
    impl RetryTextSink for Sink {
        fn begin(&mut self, _: RetryTextRow<'_>, _: &RetryStreamAdmission) -> Result<()> {
            Ok(())
        }
        fn write(&mut self, _: &[u8], _: &RetryStreamAdmission) -> Result<()> {
            if self.fail {
                Err(RetryStreamError::Store(StoreError::Backend(
                    orch_core::Error::Io {
                        context: "synthetic sink failure".into(),
                        path: None,
                        source: std::io::ErrorKind::PermissionDenied.into(),
                    },
                )))
            } else {
                Ok(())
            }
        }
    }
    #[tokio::test]
    async fn object_io_retires_the_snapshot_but_sink_io_is_only_its_own_error() {
        let (_temp, data) = crate::sqlite::test_data();
        let storage = super::super::SqliteStorage::open(
            std::sync::Arc::new(data),
            super::super::tests::without_admission_expiry(),
        )
        .unwrap();
        let caller = Caller {
            project: "p".into(),
            principal: Principal::Owner {
                identity: "synthetic".into(),
            },
        };
        storage
            .transaction(caller.clone(), Lane::Entities, |u| {
                u.put_retry(&Retry {
                    task: "a".into(),
                    attempt: 1,
                    due_at: 1,
                    error: "x".repeat(65_537),
                })
            })
            .await
            .unwrap();
        let snapshot = storage.snapshot(caller.clone()).await.unwrap();
        storage.owner.shared.disk.fail_next_stream_read();
        assert!(matches!(
            snapshot
                .read_retry_text(
                    None,
                    1,
                    Box::new(Sink { fail: false }),
                    CancellationToken::new()
                )
                .await,
            Err(RetryStreamError::Store(_))
        ));
        // The fault is one-shot; a swallowed native IO would leave this same
        // snapshot live and incorrectly make this call succeed.
        assert!(matches!(
            snapshot
                .read_retry_text(
                    None,
                    1,
                    Box::new(Sink { fail: false }),
                    CancellationToken::new()
                )
                .await,
            Err(RetryStreamError::Store(_))
        ));
        let snapshot = storage.snapshot(caller).await.unwrap();
        assert!(matches!(
            snapshot
                .read_retry_text(
                    None,
                    1,
                    Box::new(Sink { fail: true }),
                    CancellationToken::new()
                )
                .await,
            Err(RetryStreamError::Store(_))
        ));
        // A sink's own file failure must not retire a healthy database reader.
        snapshot
            .read_retry_text(
                None,
                1,
                Box::new(Sink { fail: false }),
                CancellationToken::new(),
            )
            .await
            .unwrap();
        assert_eq!(storage.owner.shared.retry_admission.used_bytes(), 0);
        drop(snapshot);
        storage.close().await.unwrap();
    }
}
