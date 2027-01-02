//! The inactive request handle of the joined runtime (S-1.1): everything a
//! daemon session may ask of the runtime, reached through a non-owning
//! reference, so that no session, observer or lazy future keeps the owner (and
//! with it storage and the data directory) alive.
//!
//! Each operation upgrades the weak owner under the request gate's handoff
//! permit, lets the runtime's own admission start the work, and drops every
//! strong share before it returns the reply future. Admitted work then belongs
//! to the runtime's drain ledger through settlement, whatever becomes of the
//! reply. A sealed, stopping or dropped owner answers
//! [`NativeReadError::Stopping`] before anything is handed out.

use std::future::Future;
use std::ops::ControlFlow;
use std::path::PathBuf;
use std::time::Instant;

use orch_core::store::wal::WalBacklog;

use crate::joined_controls::{Answer, Sample, SetRefusal, Setting};
use crate::peer_facade::{PeerListenerSnapshot, RegistryEdit, RemoveAnswer};
use crate::scheduler::metrics::TickSample;

use super::launches::{self, LaunchError, LaunchKind, LaunchTicket, Round, RoundResult};
use super::switch_writer::SwitchWriter;
use super::{
    ActiveClaim, Arc, AttachedWork, AttachmentRead, BackupRefused, Caller, CancelTask,
    DatabaseRecords, DeletionExclusion, EventPrunePass, ExportRefused, ExportReport, NativeEvents,
    NativeReadError, OwnedSemaphorePermit, Page, PageRequest, PublishedAttachments, QueryError,
    QuerySink, ReadSnapshot, Record, RequestOwner, SnapshotWork, SqliteStorage, Staging, StoreError,
    TaskCancelled, VerifiedStatus, VerifyOptions, WalFigures, WriteAttempt, WriteWork, write,
};

/// A non-owning handle onto one joined runtime. It holds the request gate and
/// a weak reference to the owner, never the owner.
pub struct JoinedRequestHandle {
    owner: RequestOwner,
}

/// What a reply future needs of a refused or started operation: nothing but
/// its own answer. Taking the started work here, not in the caller, keeps any
/// borrow of the runtime out of the returned future.
async fn detached<T, F>(started: Result<F, NativeReadError>) -> Result<T, NativeReadError>
where
    F: Future<Output = Result<T, NativeReadError>> + Send + 'static,
    T: Send + 'static,
{
    started?.await
}

impl JoinedRequestHandle {
    pub(super) fn new(owner: RequestOwner) -> Self {
        Self { owner }
    }

    /// Copy the display state while the owner can still admit a read.
    pub fn peer_listener(&self) -> Option<PeerListenerSnapshot> {
        self.owner
            .admit(|owner| owner.peer_listener.get()?.borrow().clone())
            .ok()
            .flatten()
    }

    pub(super) fn install_launches(
        &self,
        disk: Arc<dyn super::DiskProbe>,
    ) -> Result<(), LaunchError> {
        self.owner.admit(|owner| owner.install_launches(disk))?
    }

    /// Start the installed automatic loop once, under the request gate.
    pub fn start_automatic(&self) -> Result<(), LaunchError> {
        self.owner.admit(|owner| owner.start_automatic())?
    }

    /// Ask the loop for a pass. Multiple pending wakes coalesce.
    pub fn wake_automatic(&self) {
        let _ = self.owner.admit(|owner| owner.wake_automatic());
    }

    /// Whether this process has a live link to `alias`. A sealed, stopping or
    /// gone owner has none. For display only; it authorizes nothing.
    pub fn peer_online(&self, alias: &str) -> bool {
        self.owner
            .admit(|owner| owner.facade.link_online(alias))
            .unwrap_or(false)
    }

    /// One sample of [`Self::peer_online`] and, for a connected link that is
    /// not ready, the fixed public reason. For display only.
    pub fn peer_link(&self, alias: &str) -> (bool, Option<&'static str>) {
        self.owner
            .admit(|owner| owner.facade.link_shown(alias))
            .unwrap_or((false, None))
    }

    /// Open the served owner's launch log, and register a batch if requested.
    pub fn open_launch(
        &self,
        caller: Caller,
        kind: LaunchKind,
    ) -> impl Future<Output = Result<LaunchTicket, LaunchError>> + Send + 'static {
        let started = self.owner.admit(|owner| owner.open_launch(caller, kind));
        async move { launches::answer(started??).await }
    }

    /// Plan and wait for start receipts. The returned future owns the reply
    /// only. A lost reply is unknown, and the lifecycle keeps its starts.
    pub fn launch_round(
        &self,
        ticket: &LaunchTicket,
        round: Round,
    ) -> impl Future<Output = Result<RoundResult, LaunchError>> + Send + 'static {
        let started = self.owner.admit(|owner| owner.launch_round(ticket, round));
        async move {
            let (receipt, watching) = started??;
            launches::answer_round(receipt, watching).await
        }
    }

    pub fn read<T, W>(
        &self,
        caller: Caller,
        work: W,
    ) -> impl Future<Output = Result<T, NativeReadError>> + Send + 'static
    where
        T: Send + 'static,
        W: for<'s> FnOnce(&'s dyn ReadSnapshot) -> SnapshotWork<'s, T> + Send + 'static,
    {
        detached(self.owner.lend(|runtime| runtime.read(caller, work)))
    }

    /// [`Self::read`] for the bootstrap snapshot, answered only after its own
    /// reader has retired it.
    pub fn read_retired<T, W>(
        &self,
        caller: Caller,
        work: W,
    ) -> impl Future<Output = Result<T, NativeReadError>> + Send + 'static
    where
        T: Send + 'static,
        W: for<'s> FnOnce(&'s dyn ReadSnapshot) -> SnapshotWork<'s, T> + Send + 'static,
    {
        detached(
            self.owner
                .lend(|runtime| runtime.read_retired(caller, work)),
        )
    }

    pub fn read_active<T, W>(
        &self,
        caller: Caller,
        work: W,
    ) -> impl Future<Output = Result<T, NativeReadError>> + Send + 'static
    where
        T: Send + 'static,
        W: for<'s> FnOnce(&'s dyn ReadSnapshot, Vec<ActiveClaim>) -> SnapshotWork<'s, T>
            + Send
            + 'static,
    {
        detached(self.owner.lend(|runtime| runtime.read_active(caller, work)))
    }

    /// Read current claims and project rows from the pinned view after the
    /// caller's boundary handoff.
    pub fn read_active_at_pin<T, W>(
        &self,
        caller: Caller,
        after_pin: impl Future<Output = Result<(), StoreError>> + Send + 'static,
        work: W,
    ) -> impl Future<Output = Result<T, NativeReadError>> + Send + 'static
    where
        T: Send + 'static,
        W: for<'s> FnOnce(&'s dyn ReadSnapshot, Vec<ActiveClaim>) -> SnapshotWork<'s, T>
            + Send
            + 'static,
    {
        detached(
            self.owner
                .lend(|runtime| runtime.read_active_at_pin(caller, after_pin, work)),
        )
    }

    pub fn read_team_page<T, P>(
        &self,
        caller: Caller,
        page: PageRequest,
        prepare: P,
    ) -> impl Future<Output = Result<(T, OwnedSemaphorePermit), NativeReadError>> + Send + 'static
    where
        T: Send + 'static,
        P: FnMut(&Page<Record>) -> ControlFlow<T, usize> + Send + 'static,
    {
        detached(
            self.owner
                .lend(|runtime| runtime.read_team_page(caller, page, prepare)),
        )
    }

    /// Read from the pinned view after the caller's boundary handoff.
    pub fn read_team_page_at_pin<T, P>(
        &self,
        caller: Caller,
        page: PageRequest,
        after_pin: impl Future<Output = Result<(), StoreError>> + Send + 'static,
        prepare: P,
    ) -> impl Future<Output = Result<(T, OwnedSemaphorePermit), NativeReadError>> + Send + 'static
    where
        T: Send + 'static,
        P: FnMut(&Page<Record>) -> ControlFlow<T, usize> + Send + 'static,
    {
        detached(
            self.owner
                .lend(|runtime| runtime.read_team_page_at_pin(caller, page, after_pin, prepare)),
        )
    }

    pub fn read_event_array(
        &self,
        caller: Caller,
        run: String,
        last: Option<u32>,
        max_bytes: usize,
    ) -> impl Future<Output = Result<Option<Vec<u8>>, NativeReadError>> + Send + 'static {
        detached(
            self.owner
                .lend(|runtime| runtime.read_event_array(caller, run, last, max_bytes)),
        )
    }

    /// Read from the pinned view after the caller's boundary handoff.
    pub fn read_event_array_at_pin(
        &self,
        caller: Caller,
        run: String,
        last: Option<u32>,
        max_bytes: usize,
        after_pin: impl Future<Output = Result<(), StoreError>> + Send + 'static,
    ) -> impl Future<Output = Result<Option<Vec<u8>>, NativeReadError>> + Send + 'static {
        detached(self.owner.lend(|runtime| {
            runtime.read_event_array_at_pin(caller, run, last, max_bytes, after_pin)
        }))
    }

    /// Subscribe to live events from now without keeping the runtime alive.
    pub fn follow_events(&self, caller: &Caller) -> Result<NativeEvents, NativeReadError> {
        self.owner.lend(|runtime| runtime.follow_events(caller))?
    }

    /// Copy the last scheduler tick for the admitted caller without retaining the owner.
    pub fn last_tick(&self, caller: &Caller) -> Result<Option<TickSample>, NativeReadError> {
        self.owner.lend(|runtime| runtime.last_tick(caller))?
    }

    /// Read the served owner's WAL figures without retaining the runtime.
    pub fn wal_figures(&self, caller: &Caller) -> Result<WalFigures, NativeReadError> {
        self.owner.lend(|runtime| runtime.wal_figures(caller))?
    }

    pub fn read_attachment(
        &self,
        caller: Caller,
        task: String,
        name: String,
    ) -> impl Future<
        Output = Result<(AttachmentRead, Option<OwnedSemaphorePermit>), NativeReadError>,
    > + Send
    + 'static {
        detached(
            self.owner
                .lend(|runtime| runtime.read_attachment(caller, task, name)),
        )
    }

    /// Read from the pinned view after the caller's boundary handoff.
    pub fn read_attachment_at_pin(
        &self,
        caller: Caller,
        task: String,
        name: String,
        after_pin: impl Future<Output = Result<(), StoreError>> + Send + 'static,
    ) -> impl Future<
        Output = Result<(AttachmentRead, Option<OwnedSemaphorePermit>), NativeReadError>,
    > + Send
    + 'static {
        detached(
            self.owner
                .lend(|runtime| runtime.read_attachment_at_pin(caller, task, name, after_pin)),
        )
    }

    pub fn saved_dispatch(
        &self,
        caller: Caller,
    ) -> impl Future<Output = Result<Option<bool>, NativeReadError>> + Send + 'static {
        detached(self.owner.lend(|runtime| runtime.saved_dispatch(&caller)))
    }

    /// Remove a peer while the gate lends the runtime. If the owner has
    /// stopped or gone away, `edit` never runs.
    pub fn remove_remote(
        &self,
        caller: Caller,
        alias: String,
        assume_stopped: bool,
        edit: RegistryEdit,
    ) -> impl Future<Output = Result<RemoveAnswer, NativeReadError>> + Send + 'static {
        detached(
            self.owner
                .lend(|runtime| runtime.remove_remote(caller, alias, assume_stopped, edit)),
        )
    }

    /// Admit an owner switch request while the gate lends the runtime. The
    /// reply keeps only the observation. The writer owns the save even if the
    /// reply is dropped before its first poll.
    pub fn set_dispatch(
        &self,
        caller: &Caller,
        value: Setting,
    ) -> impl Future<
        Output = Result<
            Result<(Answer, Option<orch_core::store::StoreError>), SetRefusal>,
            NativeReadError,
        >,
    >
    + Send
    + 'static
    + use<> {
        let started = self.owner.admit(|owner| {
            if caller != &owner.caller {
                return Err(NativeReadError::NotPermitted);
            }
            let switch = owner.switch.get().ok_or(NativeReadError::NotPermitted)?;
            Ok(switch.set(value))
        });
        async move { Ok(started??.await) }
    }

    /// Sample the same book that settles switch writes. A stop, departed
    /// runtime or uninstalled switch has no live dispatch or batch.
    pub fn dispatch_sample(&self) -> Sample {
        self.owner
            .admit(|owner| owner.switch.get().map(SwitchWriter::sample))
            .ok()
            .flatten()
            .unwrap_or(Sample {
                dispatch_on: false,
                batch_active: false,
            })
    }

    pub fn admit_health_read(&self, caller: &Caller) -> Result<(), NativeReadError> {
        self.owner
            .lend(|runtime| runtime.admit_health_read(caller))?
    }

    pub fn health(
        &self,
        caller: Caller,
    ) -> impl Future<Output = Result<serde_json::Value, NativeReadError>> + Send + 'static {
        let sample = self.owner.lend(|runtime| runtime.health(&caller));
        async move { Ok(sample?.await?.report()) }
    }

    /// One write, owned by the runtime's write ledger from admission to its
    /// receipt. A receipt lost after admission is a store error, never a
    /// refusal: the caller cannot know whether the unit ran.
    pub fn write(
        &self,
        caller: Caller,
        work: WriteWork,
    ) -> impl Future<Output = Result<WriteAttempt, NativeReadError>> + Send + 'static {
        let receipt = self
            .owner
            .lend(|runtime| runtime.begin_write(caller, work))
            .and_then(|r| r);
        write::settle(receipt, "native write receipt lost")
    }

    /// The scratch handle of the served project.
    pub fn open_staging(&self, caller: &Caller) -> Result<Staging, NativeReadError> {
        self.owner.lend(|runtime| runtime.open_staging(caller))?
    }

    pub fn check_attachment_names(
        &self,
        caller: Caller,
        names: Vec<String>,
        work: AttachedWork,
    ) -> impl Future<Output = Result<WriteAttempt, NativeReadError>> + Send + 'static {
        let receipt = self
            .owner
            .lend(|runtime| runtime.begin_check_names(caller, names, work))
            .and_then(|r| r);
        write::settle(receipt, "native write receipt lost")
    }

    pub fn publish_attachments(
        &self,
        caller: Caller,
        files: Vec<(String, Vec<u8>)>,
    ) -> impl Future<Output = Result<PublishedAttachments, NativeReadError>> + Send + 'static {
        detached(
            self.owner
                .lend(|runtime| runtime.begin_publish_attachments(caller, files)),
        )
    }

    pub fn publish_sources<T, P>(
        &self,
        caller: Caller,
        publish: P,
    ) -> impl Future<Output = Result<T, NativeReadError>> + Send + 'static
    where
        T: Send + 'static,
        P: FnOnce(&SqliteStorage, Caller, &DeletionExclusion) -> T + Send + 'static,
    {
        detached(
            self.owner
                .lend(|runtime| runtime.begin_publish_sources(caller, publish)),
        )
    }

    /// [`Self::write`] for a task change that registers published objects. It
    /// takes custody when it starts.
    pub fn write_attached(
        &self,
        caller: Caller,
        files: PublishedAttachments,
        work: AttachedWork,
        custody: Box<dyn super::AttachmentCustody>,
    ) -> impl Future<Output = Result<WriteAttempt, NativeReadError>> + Send + 'static {
        // Refusal before admission drops the callback before its custody.
        let submission = (work, custody);
        let receipt = self
            .owner
            .lend(|runtime| runtime.begin_write_attached(caller, files, submission))
            .and_then(|r| r);
        write::settle(receipt, "native write receipt lost")
    }

    pub fn stop_agent(
        &self,
        caller: Caller,
        agent: String,
        work: WriteWork,
    ) -> impl Future<Output = Result<WriteAttempt, NativeReadError>> + Send + 'static {
        let receipt = self
            .owner
            .lend(|runtime| runtime.begin_stop_agent(caller, agent, work))
            .and_then(|r| r);
        write::settle(receipt, "agent stop receipt lost")
    }

    pub fn cancel_task(
        &self,
        caller: Caller,
        request: CancelTask,
    ) -> impl Future<Output = Result<TaskCancelled, NativeReadError>> + Send + 'static {
        let written = Arc::default();
        let receipt = self
            .owner
            .lend(|runtime| runtime.begin_cancel_task(caller, request, Arc::clone(&written)))
            .and_then(|r| r);
        async move {
            let settled = write::settle(receipt, "task cancel receipt lost").await;
            let recorded = written.lock().unwrap_or_else(|e| e.into_inner()).take();
            // The job that ran this cancellation is gone with its answer. Its
            // writer kept the unit, so what it recorded stands in for the
            // answer: a receipt, or its own refusal, or nothing submitted.
            match (settled, recorded) {
                (Err(NativeReadError::Store(error)), Some(recorded)) => match recorded {
                    Ok(outcome) => Ok(TaskCancelled::Failed { error, outcome }),
                    Err(refused) => Err(refused),
                },
                (settled, _) => settled,
            }
        }
    }

    /// Start one R38 pause under the request gate. A lost answer leaves the
    /// transition in the owner's drain ledger and has unknown execution. A
    /// stored reply is answered before the lifecycle's barrier can refuse it.
    pub fn pause_goal(
        &self,
        caller: Caller,
        goal: String,
        expected: Option<orch_core::store::Revision>,
        key: Option<(String, String)>,
    ) -> impl Future<
        Output = Result<crate::orchestrator::lifecycle_v2::pause::JoinedAnswer, NativeReadError>,
    > + Send
    + 'static {
        let receipt = self
            .owner
            .lend(|runtime| {
                if !matches!(caller.principal, orch_core::store::Principal::Owner { .. }) {
                    return Err(NativeReadError::NotPermitted);
                }
                runtime.admit_request(caller, |owner, caller| {
                    let lifecycle = owner.lifecycle.clone();
                    owner.transitions.start(async move {
                        lifecycle
                            .pause_joined_goal(caller, goal, expected, key)
                            .await
                    })
                })
            })
            .and_then(|started| started);
        write::settle(receipt, "goal pause receipt lost")
    }

    /// Sweep expired context. An outer error precedes submission; an inner one
    /// means some changes may have committed.
    pub fn expire_context(
        &self,
        caller: Caller,
        now: String,
    ) -> impl Future<Output = Result<(usize, Option<NativeReadError>), NativeReadError>> + Send + 'static
    {
        let receipt = self
            .owner
            .lend(|runtime| {
                runtime.admit_request(caller, |owner, caller| owner.begin_expiry(caller, now))
            })
            .and_then(|r| r);
        write::settle_expiry(receipt)
    }

    pub fn database_records(
        &self,
        caller: Caller,
    ) -> impl Future<Output = Result<(WalBacklog, DatabaseRecords), NativeReadError>> + Send + 'static
    {
        detached(self.owner.lend(|runtime| runtime.database_records(caller)))
    }

    /// Read the inactive status suppliers after local owner session admission.
    #[cfg(target_os = "linux")]
    pub fn status_suppliers(
        &self,
        caller: Caller,
        origin: crate::db_status::Origin,
        timeout: std::time::Duration,
        now: impl Fn() -> Instant + Send + Sync + 'static,
    ) -> impl Future<Output = Result<super::StatusSuppliers, NativeReadError>> + Send + 'static
    {
        detached(
            self.owner
                .lend(|runtime| runtime.status_suppliers(caller, origin, timeout, now)),
        )
    }

    /// Join host facts after retiring the admitted status snapshot.
    #[cfg(target_os = "linux")]
    pub fn status_with_host<H, F, T>(
        &self,
        caller: Caller,
        origin: crate::db_status::Origin,
        timeout: std::time::Duration,
        now: impl Fn() -> Instant + Send + Sync + 'static,
        host: H,
    ) -> impl Future<Output = Result<(WalBacklog, super::StatusSuppliers, T), NativeReadError>>
    + Send
    + 'static
    where
        H: FnOnce(Instant) -> F + Send + 'static,
        F: Future<Output = T> + Send + 'static,
        T: Send + 'static,
    {
        detached(
            self.owner
                .lend(|runtime| runtime.status_with_host(caller, origin, timeout, now, host)),
        )
    }

    pub fn verify_database(
        &self,
        caller: Caller,
        options: VerifyOptions,
    ) -> impl Future<Output = Result<VerifiedStatus, NativeReadError>> + Send + 'static {
        detached(
            self.owner
                .lend(|runtime| runtime.verify_database(caller, options)),
        )
    }

    pub fn query_database<S: QuerySink>(
        &self,
        caller: Caller,
        statement: String,
        limit: Option<u32>,
        deadline: Instant,
        sink: S,
    ) -> impl Future<Output = Result<Result<S, QueryError<S::Error>>, NativeReadError>> + Send + 'static
    {
        detached(
            self.owner
                .lend(|runtime| runtime.query_database(caller, statement, limit, deadline, sink)),
        )
    }

    /// Admit a standalone backup under the owner gate and return its reply.
    ///
    /// Dropping the reply leaves the admitted copy with the runtime.
    pub fn back_up(
        &self,
        caller: Caller,
    ) -> impl Future<Output = Result<Result<String, BackupRefused>, NativeReadError>> + Send + 'static
    {
        detached(self.owner.lend(|runtime| runtime.back_up(caller)))
    }

    /// Admit an archive export under the owner gate and return its reply.
    ///
    /// The export retains its destination and settles even if the reply is dropped.
    pub fn export_archive<S>(
        &self,
        caller: Caller,
        to: PathBuf,
        started: S,
    ) -> impl Future<Output = Result<Result<ExportReport, ExportRefused>, NativeReadError>>
    + Send
    + 'static
    where
        S: FnOnce(&str) -> std::io::Result<()> + Send + 'static,
    {
        detached(
            self.owner
                .lend(|runtime| runtime.export_archive(caller, to, started)),
        )
    }

    /// The prune gate owns the pass and any submitted batch through Stop.
    pub fn begin_event_prune(&self, caller: Caller) -> Result<EventPrunePass, NativeReadError> {
        self.owner
            .lend(|runtime| runtime.begin_event_prune(caller))?
    }
}

#[cfg(test)]
mod tests {
    use super::super::RequestGate;
    use super::*;
    use orch_core::store::Principal;
    use std::sync::Weak;
    use std::sync::atomic::Ordering;

    #[tokio::test]
    async fn copies_refuse_a_dropped_owner_and_a_closed_gate() {
        let gate = Arc::new(RequestGate::default());
        let handle = JoinedRequestHandle::new(RequestOwner {
            gate: gate.clone(),
            owner: Weak::new(),
            upgrades: Default::default(),
        });
        let caller = Caller {
            project: "invented".into(),
            principal: Principal::Owner {
                identity: "local_owner".into(),
            },
        };
        for (close, expected_upgrades) in [(false, 1), (true, 0)] {
            if close {
                gate.close();
            }
            let before_backup = handle.owner.upgrades.load(Ordering::Relaxed);
            assert!(matches!(
                handle.back_up(caller.clone()).await,
                Err(NativeReadError::Stopping)
            ));
            let before_export = handle.owner.upgrades.load(Ordering::Relaxed);
            assert_eq!(
                before_export - before_backup,
                expected_upgrades,
                "backup owner upgrade attempts with gate closed={close}"
            );
            assert!(matches!(
                handle
                    .export_archive(
                        caller.clone(),
                        PathBuf::from("/invented/archive.tar"),
                        |_| panic!("a stopped export gave a notice"),
                    )
                    .await,
                Err(NativeReadError::Stopping)
            ));
            assert_eq!(
                handle.owner.upgrades.load(Ordering::Relaxed) - before_export,
                expected_upgrades,
                "export owner upgrade attempts with gate closed={close}"
            );
        }
    }

    #[test]
    fn last_tick_refuses_a_dropped_owner_and_a_closed_gate() {
        let root = tempfile::tempdir().expect("an invented project");
        let gate = Arc::new(RequestGate::default());
        let handle = JoinedRequestHandle::new(RequestOwner {
            gate: gate.clone(),
            owner: Weak::new(),
            upgrades: Default::default(),
        });
        let caller = Caller {
            project: root.path().to_str().expect("a UTF-8 fixture path").into(),
            principal: Principal::Owner {
                identity: "synthetic".into(),
            },
        };
        assert!(matches!(
            handle.last_tick(&caller),
            Err(NativeReadError::Stopping)
        ));
        assert_eq!(handle.owner.upgrades.load(Ordering::Relaxed), 1);
        assert!(matches!(
            handle.wal_figures(&caller),
            Err(NativeReadError::Stopping)
        ));
        assert_eq!(handle.owner.upgrades.load(Ordering::Relaxed), 2);
        gate.close();
        assert!(matches!(
            handle.last_tick(&caller),
            Err(NativeReadError::Stopping)
        ));
        assert!(matches!(
            handle.wal_figures(&caller),
            Err(NativeReadError::Stopping)
        ));
        assert_eq!(handle.owner.upgrades.load(Ordering::Relaxed), 2);
    }

    #[tokio::test]
    async fn status_suppliers_refuse_stop_before_sampling_the_clock() {
        let gate = Arc::new(RequestGate::default());
        gate.close();
        let handle = JoinedRequestHandle::new(RequestOwner {
            gate,
            owner: Weak::new(),
            upgrades: Default::default(),
        });
        let caller = Caller {
            project: "synthetic".into(),
            principal: Principal::Owner {
                identity: "synthetic".into(),
            },
        };
        assert!(matches!(
            handle
                .status_suppliers(
                    caller.clone(),
                    crate::db_status::Origin::Local,
                    std::time::Duration::from_secs(5),
                    || panic!("refused read sampled its clock")
                )
                .await,
            Err(NativeReadError::Stopping)
        ));
        assert!(matches!(
            handle
                .status_with_host(
                    caller,
                    crate::db_status::Origin::Local,
                    std::time::Duration::from_secs(5),
                    || panic!("refused report sampled its clock"),
                    |_| -> std::future::Ready<()> {
                        panic!("refused report reached its host supplier")
                    },
                )
                .await,
            Err(NativeReadError::Stopping)
        ));
        assert_eq!(handle.owner.upgrades.load(Ordering::Relaxed), 0);
    }
}
