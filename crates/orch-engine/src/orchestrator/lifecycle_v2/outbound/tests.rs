//! The remote claim on real SQLite, with a scripted link in place of a socket.
//! No Agent row exists for the worker's agent at any point; every case checks
//! that, and the durable state and effect counts, not only the return value.
use super::*;
#[cfg(target_os = "linux")]
use orch_infra::{
    data_dir::DataDirError,
    process::EnvSnapshot,
    skills::FileSkillLoader,
    sqlite::SqliteStorage,
    storage::{Paths, remote::FileRemoteStore},
    template::LiquidTemplateEngine,
};
mod park_write;
#[cfg(target_os = "linux")]
mod passage;
mod removal;
pub(crate) use park_write::ParkWrite;
mod report;
mod stop;
mod terminal;
use crate::{
    container::finish_spool::port::{DecisionContext, FinishPolicy, FinishRecord},
    peer_facade::runtime::PeerRuns,
};
use async_trait::async_trait;
use orch_core::{
    remote::{
        RemoteBridge, RemoteExecuteHandle, RemoteExecutionAuthority, RemoteOutcome, RemoteRunEvent,
    },
    store::{
        Lane, Record, StorageExt,
        finish::RunOutcome,
        leases::restart::{ExecutionIdentity, KnownPeerClosure, PeerDiscovery, PeerTransition},
        request_keys::{KeyCheck, RequestScope},
    },
};
use orch_infra::{
    data_dir::{DataDir, Holder, LockKind},
    sqlite::{
        StorageOptions,
        test_support::{self, CommitControl, CommitFault},
    },
};
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
};

pub(crate) const ALIAS: &str = "worker";
pub(crate) const REMOTE: &str = "w-agent@worker";
pub(crate) const CONTROLLER: &str = "controller-1";
/// The worker instance the scripted link holds until `replace_worker`.
pub(crate) const INSTANCE: &str = "worker-instance-1";

/// Request keys are 16 to 128 characters; the tests name them briefly.
pub(crate) fn full(key: &str) -> String {
    format!("request-{key}-0123456789")
}

pub(crate) fn caller() -> Caller {
    Caller {
        project: "outbound-claim".into(),
        principal: orch_core::store::Principal::Owner {
            identity: "synthetic".into(),
        },
    }
}

/// The advertised agent as the directory projects it: qualified ID and alias.
pub(crate) fn projection() -> Agent {
    let mut agent = orch_core::test_support::make_agent();
    agent.id = REMOTE.into();
    agent.name = "WAgent@worker".into();
    agent.adapter = "remote".into();
    agent.autonomous = Some(false);
    agent.remote = Some(orch_domain::RemoteRef {
        alias: ALIAS.into(),
        online: true,
    });
    agent
}

fn reservation_input(task: &Record, run: &str, key: &str) -> ClaimInput {
    ClaimInput {
        selection: RemoteClaimRequest {
            task_id: task.entity.id().into(),
            task_revision: task.revision,
            agent_id: REMOTE.into(),
            run_id: run.into(),
            now_ms: 1_000,
            prompt: format!("prompt for {run}"),
            workspace_path: format!("remote:{ALIAS}"),
        },
        projection: projection(),
        explicit: false,
        key: full(key),
        hash: crate::container::held_launch::request_hash(b"body"),
        controller: CONTROLLER.into(),
        alias: ALIAS.into(),
        plan: None,
    }
}

/// Exercise the production reservation body on the recovery fixture's store.
pub(crate) fn reserve_with_readback(
    unit: &mut dyn UnitOfWork,
    session: &RestartSession,
    task: &Record,
    run: &str,
    sqlite: bool,
) -> orch_core::store::Result<Claimed> {
    let input = reservation_input(task, run, run);
    let scope = RequestScope::of(unit.caller(), &input.key)?;
    let retry = unit.get_retry(task.entity.id())?;
    let leases = unit.list_leases()?;
    let result = reserve_remote_start(unit, session, input)?;
    if matches!(result, Claimed::Refused(_)) {
        assert_eq!(
            unit.get(EntityKind::Task, task.entity.id())?.as_ref(),
            Some(task)
        );
        assert_eq!(unit.get_retry(task.entity.id())?, retry);
        assert_eq!(unit.list_leases()?, leases);
        assert!(unit.get(EntityKind::Run, run)?.is_none());
        assert!(matches!(
            unit.check_request_key(
                &scope,
                "run.start",
                &crate::container::held_launch::request_hash(b"body"),
                1_000,
            )?,
            KeyCheck::New
        ));
        if sqlite {
            assert!(unit.get_peer_reservation(ALIAS, run)?.is_none());
        }
    }
    Ok(result)
}

/// A scripted link: the pin/submit contract of the real authority, with
/// switches for the failures a transport can have, and a record of every call.
pub(crate) struct Link {
    pub(crate) calls: Mutex<Vec<String>>,
    pub(crate) sent: Mutex<Vec<orch_core::remote::RemoteSubmit>>,
    pub(crate) senders: Mutex<BTreeMap<String, tokio::sync::mpsc::UnboundedSender<RemoteRunEvent>>>,
    pub(crate) storage: Arc<orch_infra::sqlite::SqliteStorage>,
    issuer: Box<dyn orch_core::store::leases::restart::PeerAuthority>,
    link: Mutex<Option<Box<dyn orch_core::store::leases::restart::PeerLink>>>,
    pub(crate) controller: Mutex<String>,
    worker: Mutex<String>,
    pinned: Mutex<BTreeMap<String, String>>,
    legacy_pins: Mutex<std::collections::BTreeSet<String>>,
    released: Mutex<Vec<(String, String, String)>>,
    pub(crate) fail_release_pin: std::sync::atomic::AtomicBool,
    pin_launch: Mutex<Option<Arc<Launch>>>,
    pub(crate) refuse_pin: std::sync::atomic::AtomicBool,
    pub(crate) fail_submit: std::sync::atomic::AtomicBool,
    /// The enqueue unwinds, as a defect in the transport would.
    pub(crate) panic_submit: std::sync::atomic::AtomicBool,
    /// The transport's answer to the native frame-fit question.
    pub(crate) refuse_preflight: std::sync::atomic::AtomicBool,
    pub(crate) preflights: std::sync::atomic::AtomicUsize,
    /// When set, the next preflight reports it has begun, then waits to be
    /// released, so a test can look at the runtime while it is pending.
    pub(crate) preflight_gate:
        Mutex<Option<(std::sync::mpsc::Sender<()>, std::sync::mpsc::Receiver<()>)>>,
    /// The outcome a trusted terminal Attach would confirm. None: the worker
    /// has supplied no trusted observation, so a hint stands alone.
    pub(crate) terminal: Mutex<Option<RemoteOutcome>>,
    pub(crate) submit_events: Mutex<Vec<RemoteRunEvent>>,
    pub(crate) terminal_at_submit: std::sync::atomic::AtomicBool,
    /// The link's original binding names another controller.
    pub(crate) wrong_controller: std::sync::atomic::AtomicBool,
    /// The terminal challenge is superseded before it is confirmed.
    pub(crate) stale_terminal: std::sync::atomic::AtomicBool,
    /// Disconnect this link once after the terminal proof has been confirmed.
    pub(crate) terminal_turnover: std::sync::atomic::AtomicBool,
    pub(crate) ack_fails: std::sync::atomic::AtomicBool,
}
impl Link {
    pub(crate) fn new(
        storage: Arc<orch_infra::sqlite::SqliteStorage>,
        issuer: Box<dyn orch_core::store::leases::restart::PeerAuthority>,
    ) -> Arc<Self> {
        Arc::new(Self {
            calls: Mutex::default(),
            sent: Mutex::default(),
            senders: Mutex::default(),
            storage,
            issuer,
            link: Mutex::default(),
            controller: Mutex::new(CONTROLLER.into()),
            worker: Mutex::new(INSTANCE.into()),
            pinned: Mutex::default(),
            legacy_pins: Mutex::default(),
            released: Mutex::default(),
            fail_release_pin: Default::default(),
            pin_launch: Mutex::default(),
            refuse_pin: Default::default(),
            fail_submit: Default::default(),
            panic_submit: Default::default(),
            refuse_preflight: Default::default(),
            preflights: Default::default(),
            preflight_gate: Mutex::default(),
            terminal: Mutex::default(),
            submit_events: Mutex::default(),
            terminal_at_submit: Default::default(),
            wrong_controller: Default::default(),
            stale_terminal: Default::default(),
            terminal_turnover: Default::default(),
            ack_fails: Default::default(),
        })
    }
    pub(crate) fn calls(&self) -> Vec<String> {
        self.calls.lock().unwrap().clone()
    }
    pub(crate) fn count(&self, what: &str) -> usize {
        self.calls
            .lock()
            .unwrap()
            .iter()
            .filter(|call| call.starts_with(what))
            .count()
    }
    /// A different worker instance takes the alias.
    pub(crate) fn replace_worker(&self) {
        *self.worker.lock().unwrap() = "worker-instance-2".into();
    }
    pub(crate) fn send(&self, key: &str, event: RemoteRunEvent) {
        self.senders
            .lock()
            .unwrap()
            .get(key)
            .unwrap()
            .send(event)
            .unwrap();
    }
}
#[async_trait]
impl RemoteExecutionAuthority for Link {
    fn pin_original(&self, _alias: &str, key: &str) -> orch_core::Result<()> {
        self.calls.lock().unwrap().push(format!("pin:{key}"));
        if self.refuse_pin.load(std::sync::atomic::Ordering::Acquire) {
            return Err(orch_core::Error::other("link unavailable"));
        }
        let worker = self.worker.lock().expect("worker instance").clone();
        self.pinned
            .lock()
            .expect("pinned table")
            .insert(key.into(), worker);
        self.legacy_pins
            .lock()
            .expect("legacy pin table")
            .insert(key.into());
        Ok(())
    }
    /// The pin of the real authority: refuses, storing nothing, when the
    /// instance on the link is not the one the dispatch was selected under, or
    /// when a pin already exists for the key.
    fn pin_selected(&self, _alias: &str, key: &str, worker: &str) -> orch_core::Result<()> {
        if let Some(launch) = self.pin_launch.lock().expect("launch witness").take() {
            assert!(
                launch.sample().effect_possible,
                "admission must precede pinning"
            );
        }
        self.calls.lock().unwrap().push(format!("pin:{key}"));
        if self.refuse_pin.load(std::sync::atomic::Ordering::Acquire) {
            return Err(orch_core::Error::other("link unavailable"));
        }
        let mut pinned = self.pinned.lock().expect("pinned table");
        if pinned.contains_key(key) {
            return Err(orch_core::Error::other(
                "Original peer submission already attempted, rehydrated or pinned",
            ));
        }
        let current = self.worker.lock().unwrap().clone();
        if current != worker {
            return Err(orch_core::Error::other("worker instance replaced"));
        }
        pinned.insert(key.into(), current);
        Ok(())
    }
    fn release_selected_pin(
        &self,
        alias: &str,
        key: &str,
        worker: &str,
    ) -> orch_core::Result<bool> {
        if self
            .fail_release_pin
            .load(std::sync::atomic::Ordering::Acquire)
        {
            return Err(orch_core::Error::other(
                "Peer execution authority unavailable",
            ));
        }
        self.released.lock().expect("released pin log").push((
            alias.into(),
            key.into(),
            worker.into(),
        ));
        let mut pinned = self.pinned.lock().expect("pinned table");
        let legacy = self.legacy_pins.lock().expect("legacy pin table");
        let matches = !legacy.contains(key) && pinned.get(key).is_some_and(|w| w == worker);
        if matches {
            pinned.remove(key);
        }
        Ok(matches)
    }
    /// Asked before any pin or claim; it records nothing in `calls`.
    fn preflight_original(&self, _: &orch_core::remote::RemoteSubmit) -> orch_core::Result<()> {
        self.preflights
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        let gate = self.preflight_gate.lock().unwrap().take();
        if let Some((entered, release)) = gate {
            entered.send(()).unwrap();
            release.recv().unwrap();
        }
        if self
            .refuse_preflight
            .load(std::sync::atomic::Ordering::Acquire)
        {
            return Err(orch_core::Error::other("frame does not fit"));
        }
        Ok(())
    }
    fn submit_original(
        &self,
        request: orch_core::remote::RemoteSubmit,
    ) -> orch_core::Result<RemoteExecuteHandle> {
        let key = request.exec_key.clone();
        self.calls.lock().unwrap().push(format!("submit:{key}"));
        let pinned = self.pinned.lock().expect("pinned table").remove(&key);
        self.legacy_pins
            .lock()
            .expect("legacy pin table")
            .remove(&key);
        if pinned.as_deref() != Some(self.worker.lock().unwrap().as_str()) {
            return Err(orch_core::Error::other("link replaced after the claim"));
        }
        if self.fail_submit.load(std::sync::atomic::Ordering::Acquire) {
            return Err(orch_core::Error::other("enqueue failed"));
        }
        if self.panic_submit.load(std::sync::atomic::Ordering::Acquire) {
            panic!("scripted transport unwind");
        }
        self.sent.lock().unwrap().push(request);
        let (sender, receiver) = tokio::sync::mpsc::unbounded_channel();
        for event in std::mem::take(&mut *self.submit_events.lock().expect("scripted events")) {
            sender.send(event).expect("scripted receiver exists");
        }
        self.senders.lock().unwrap().insert(key, sender);
        Ok(RemoteExecuteHandle {
            pid: 0,
            events: Box::pin(futures::stream::unfold(
                receiver,
                |mut receiver| async move { receiver.recv().await.map(|event| (event, receiver)) },
            )),
        })
    }
    fn original_binding(&self, alias: &str, key: &str) -> orch_core::Result<ExecutionIdentity> {
        let controller = if self
            .wrong_controller
            .load(std::sync::atomic::Ordering::Acquire)
        {
            "someone-else".into()
        } else {
            self.controller.lock().expect("scripted controller").clone()
        };
        Ok(ExecutionIdentity::PeerV2 {
            controller_id: controller,
            alias: alias.into(),
            execution_key: key.into(),
            worker_task_id: "mirror".into(),
            session: format!("worker:{}", "n".repeat(32)),
        })
    }
    fn acknowledge_closed(&self, closure: &KnownPeerClosure) -> orch_core::Result<()> {
        let key = &closure.reservation().execution_key;
        if self.ack_fails.load(std::sync::atomic::Ordering::Acquire) {
            self.calls
                .lock()
                .unwrap()
                .push(format!("ack-refused:{key}"));
            return Err(orch_core::Error::other("acknowledgement refused"));
        }
        self.calls.lock().unwrap().push(format!("closed-ack:{key}"));
        Ok(())
    }
    async fn observe_terminal(
        &self,
        request: PeerTransition,
    ) -> orch_core::Result<Arc<RemoteOutcome>> {
        if self
            .terminal_at_submit
            .load(std::sync::atomic::Ordering::Acquire)
        {
            self.calls
                .lock()
                .expect("scripted calls")
                .push("terminal-observation".into());
        }
        let refused = |e: orch_core::store::StoreError| orch_core::Error::other(e.to_string());
        let outcome = self
            .terminal
            .lock()
            .unwrap()
            .clone()
            .ok_or_else(|| orch_core::Error::other("no trusted terminal observation"))?;
        let mut current_link = self.link.lock().unwrap();
        if current_link.is_none() {
            *current_link = Some(self.issuer.link(ALIAS).map_err(refused)?);
        }
        let link = current_link.as_ref().expect("scripted link");
        let challenge = if self
            .terminal_at_submit
            .load(std::sync::atomic::Ordering::Acquire)
        {
            link.challenge_original_terminal(request.clone())
        } else {
            link.challenge(request.clone())
        }
        .map_err(refused)?;
        if self
            .stale_terminal
            .load(std::sync::atomic::Ordering::Acquire)
        {
            // A newer challenge for the same key supersedes the first.
            let _newer = link.challenge(request).map_err(refused)?;
        }
        let proof = challenge.confirm_terminal(outcome).map_err(refused)?;
        if self
            .terminal_turnover
            .swap(false, std::sync::atomic::Ordering::AcqRel)
        {
            link.invalidate();
            self.calls
                .lock()
                .expect("scripted calls")
                .push("terminal-link-disconnected".into());
            *current_link = None;
        }
        Ok(proof)
    }
    async fn observe(&self, request: PeerTransition) -> orch_core::Result<()> {
        if self
            .terminal_at_submit
            .load(std::sync::atomic::Ordering::Acquire)
        {
            return Err(orch_core::Error::other(
                "scripted mirror is already finished",
            ));
        }
        let mut link = self.link.lock().unwrap();
        if link.is_none() {
            *link = Some(self.issuer.link(ALIAS).unwrap());
        }
        link.as_ref()
            .unwrap()
            .challenge(request)
            .unwrap()
            .confirm()
            .unwrap();
        Ok(())
    }
}
#[async_trait]
impl RemoteBridge for Link {
    fn submit(&self, _: orch_core::remote::RemoteSubmit) -> orch_core::Result<RemoteExecuteHandle> {
        unreachable!("the native path never uses the legacy bridge submit")
    }
    async fn cancel(&self, _: &str, _: &str) -> orch_core::Result<()> {
        Ok(())
    }
    async fn send_msg(&self, _: &str, _: &orch_domain::Message) -> orch_core::Result<()> {
        unreachable!()
    }
    async fn ack_finished(&self, _: &str, key: &str) -> orch_core::Result<()> {
        // The ack follows the committed close: no lease remains for the run.
        assert!(
            self.storage
                .read(caller())
                .await
                .unwrap()
                .read_leases()
                .await
                .unwrap()
                .iter()
                .all(|lease| lease.run != key)
        );
        self.calls.lock().unwrap().push(format!("ack:{key}"));
        Ok(())
    }
}

pub(crate) struct Fixture {
    pub(crate) _temp: tempfile::TempDir,
    pub(crate) storage: Arc<orch_infra::sqlite::SqliteStorage>,
    pub(crate) faults: CommitControl,
    pub(crate) runs: Arc<PeerRuns>,
    pub(crate) link: Arc<Link>,
    pub(crate) session: RestartSession,
}

const BOOT: &str = "00000000-0000-4000-8000-000000000001";

#[derive(Debug, Default)]
struct Reads {
    taken: usize,
    allowed: Option<usize>,
}
/// A scripted byte source below the real elapsed guard (as the E148 tests
/// use): every read succeeds until the script allows no more, after which each
/// one fails and the guard latches a permanent stop. Reads are counted, so a
/// stop is placed at an exact sample, not at a time.
#[derive(Debug, Clone, Default)]
pub(crate) struct Stops(Arc<Mutex<Reads>>);
impl Stops {
    pub(crate) fn reads(&self) -> usize {
        self.0.lock().unwrap().taken
    }
    /// Only the first `total` reads (the baseline counts) succeed.
    pub(crate) fn allow_reads(&self, total: usize) {
        self.0.lock().unwrap().allowed = Some(total);
    }
}
impl orch_infra::clock::ElapsedSource for Stops {
    fn read(&mut self, session: &str) -> std::io::Result<orch_core::clock::ElapsedSample> {
        let mut reads = self.0.lock().unwrap();
        reads.taken += 1;
        if reads.allowed.is_some_and(|allowed| reads.taken > allowed) {
            return Err(std::io::Error::other("scripted stop"));
        }
        Ok(orch_core::clock::ElapsedSample {
            origin: orch_core::clock::ElapsedOrigin {
                boot_id: BOOT.into(),
                session: session.into(),
            },
            millis: 1_000 + reads.taken as u64,
        })
    }
}

/// Whether the outward error is the typed elapsed stop, not a StaleEpoch store
/// error or a phase string.
pub(crate) fn is_elapsed_stopped(error: &Error) -> bool {
    matches!(error, Error(coordinator::Error::ElapsedStopped(_)))
}

pub(crate) async fn fixture() -> Fixture {
    fixture_with(None).await
}

pub(crate) async fn fixture_with(
    source: Option<Box<dyn orch_infra::clock::ElapsedSource>>,
) -> Fixture {
    let f = fixture_open(source).await;
    f.install();
    f
}

/// The same fixture before its transport is installed: no phase is admitted.
pub(crate) async fn fixture_open(
    source: Option<Box<dyn orch_infra::clock::ElapsedSource>>,
) -> Fixture {
    let temp = tempfile::tempdir().unwrap();
    let data = Arc::new(
        DataDir::acquire(
            &temp.path().join("data"),
            &Holder {
                kind: LockKind::Daemon,
                pid: std::process::id(),
                started_at: "synthetic".into(),
                binary_version: "test".into(),
                executable: "synthetic".into(),
            },
        )
        .unwrap(),
    );
    let (storage, faults) = test_support::open(data.clone(), StorageOptions::default()).unwrap();
    let storage = Arc::new(storage);
    let authority = Arc::new(match source {
        Some(source) => crate::container::restart_authority::Authority::begin_with_source(
            storage.clone(),
            caller(),
            source,
        )
        .await
        .unwrap(),
        None => crate::container::restart_authority::Authority::begin(storage.clone(), caller())
            .await
            .unwrap(),
    });
    let session = authority.session.clone();
    let runs = Arc::new(
        PeerRuns::new(
            caller(),
            authority,
            storage.install_peer_authority(&data).unwrap(),
        )
        .await
        .unwrap(),
    );
    let link = Link::new(storage.clone(), runs.take_issuer().unwrap());
    runs.prepare().await.unwrap();
    Fixture {
        _temp: temp,
        storage,
        faults,
        runs,
        link,
        session,
    }
}

impl Fixture {
    pub(crate) fn install(&self) {
        self.runs
            .install(self.link.clone(), self.link.clone(), vec![])
            .unwrap();
    }
    /// Seeds one task. The storage answers a request that waited past its
    /// queue deadline "overloaded" and never commits it, so a fixture write
    /// starved by a heavily loaded host is retried; nothing else is.
    pub(crate) async fn seed(
        &self,
        id: &str,
        edit: impl Fn(&mut Task) + Clone + Send + 'static,
    ) -> Record {
        let mut waited = 0;
        loop {
            let (id, edit) = (id.to_owned(), edit.clone());
            let seeded = self
                .storage
                .transaction(caller(), Lane::Entities, move |u| {
                    let mut task = orch_core::test_support::make_task();
                    task.id = id;
                    task.workspace_mode = Some(orch_domain::WorkspaceMode::Shared);
                    edit(&mut task);
                    u.create(Entity::Task(Box::new(task)))
                })
                .await;
            match seeded {
                Err(StoreError::Backend(error))
                    if waited < 20 && error.to_string() == "overloaded" =>
                {
                    waited += 1;
                    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
                }
                other => break other.unwrap(),
            }
        }
    }
    pub(crate) async fn task(&self, id: &str) -> Record {
        self.storage
            .read(caller())
            .await
            .unwrap()
            .get(EntityKind::Task, id)
            .await
            .unwrap()
            .unwrap()
    }
    pub(crate) fn input(&self, task: &Record, run: &str, key: &str) -> ClaimInput {
        reservation_input(task, run, key)
    }
    pub(crate) fn submit(&self, run: &str) -> orch_core::remote::RemoteSubmit {
        orch_core::remote::RemoteSubmit {
            alias: ALIAS.into(),
            exec_key: run.into(),
            agent_id: "w-agent".into(),
            from: "cli".into(),
            prompt: format!("prompt for {run}"),
            title: "t".into(),
            priority: 3,
            review_criteria: vec![],
            goal_id: None,
        }
    }
    /// The claim through the one runtime entry; the phase's own result.
    pub(crate) async fn claim(
        &self,
        input: ClaimInput,
    ) -> Arc<std::result::Result<Phase, runtime::Error>> {
        self.claim_for(INSTANCE, input).await
    }
    /// The same claim, selected under the worker instance `worker`.
    pub(crate) async fn claim_for(
        &self,
        worker: &str,
        input: ClaimInput,
    ) -> Arc<std::result::Result<Phase, runtime::Error>> {
        let run = input.selection.run_id.clone();
        let submit = self.submit(&run);
        self.runs
            .claim(
                submit,
                self.runs.aliases.number(ALIAS),
                worker.into(),
                Box::new(move |unit, session| reserve_remote_start(unit, session, input)),
            )
            .unwrap()
            .wait()
            .await
            .unwrap()
    }
    pub(crate) async fn agents(&self) -> usize {
        coordinator::rows(
            self.storage.read(caller()).await.unwrap().as_ref(),
            Filter::Agents,
        )
        .await
        .map_err(|e| e.to_string())
        .unwrap()
        .len()
    }
    /// Everything a refused or failed claim must not change.
    pub(crate) async fn durable(&self) -> Durable {
        let view = self.storage.read(caller()).await.unwrap();
        let mut tasks = coordinator::rows(
            view.as_ref(),
            Filter::Tasks {
                status: None,
                goal: None,
            },
        )
        .await
        .map_err(|e| e.to_string())
        .unwrap();
        tasks.sort_by(|a, b| a.entity.id().cmp(b.entity.id()));
        let runs = coordinator::rows(
            view.as_ref(),
            Filter::Runs {
                task: None,
                agent: None,
                finished_since: None,
            },
        )
        .await
        .map_err(|e| e.to_string())
        .unwrap();
        Durable {
            tasks,
            runs,
            leases: view.read_leases().await.unwrap(),
            reservations: view.read_peer_discovery().await.unwrap(),
            retries: {
                let mut rows = Vec::new();
                let mut after = None;
                loop {
                    let page = view.read_retries(after.as_ref(), 100).await.unwrap();
                    rows.extend(page.rows);
                    match page.next {
                        Some(cursor) => after = Some(cursor),
                        None => break rows,
                    }
                }
            },
            agents: self.agents().await,
        }
    }
    pub(crate) async fn key(&self, key: &str) -> KeyCheck {
        let scope = RequestScope::of(&caller(), &full(key)).unwrap();
        let hash = crate::container::held_launch::request_hash(b"body");
        self.storage
            .transaction(caller(), Lane::Entities, move |u| {
                u.check_request_key(&scope, "run.start", &hash, 1_000)
            })
            .await
            .unwrap()
    }
}
#[derive(Debug, PartialEq)]
pub(crate) struct Durable {
    tasks: Vec<Record>,
    runs: Vec<Record>,
    leases: Vec<orch_core::store::leases::Lease>,
    /// The original reservations as stored, not how many there are.
    reservations: Vec<PeerDiscovery>,
    retries: Vec<orch_core::store::retries::Retry>,
    agents: usize,
}

fn created(phase: &Arc<std::result::Result<Phase, runtime::Error>>) -> &Created {
    match phase.as_ref() {
        Ok(Phase::Claimed(Claimed::Created(created))) => created,
        other => panic!("not created: {other:?}"),
    }
}
fn refused(phase: &Arc<std::result::Result<Phase, runtime::Error>>) -> &Refusal {
    match phase.as_ref() {
        Ok(Phase::Claimed(Claimed::Refused(reason))) => reason,
        other => panic!("not refused: {other:?}"),
    }
}

impl Acceptance for Link {
    fn accept_original(
        &self,
        request: orch_core::remote::RemoteSubmit,
        permit: &dyn Fn() -> bool,
    ) -> joined_controls::Accepted {
        if permit() {
            return joined_controls::Accepted::Accepted(
                self.submit_original(request).expect("synthetic Submit"),
            );
        }
        joined_controls::Accepted::Returned {
            request: Box::new(request),
            reason: "permission refused".into(),
        }
    }

    fn discard_unsent(&self, _: &str, _: &str) -> bool {
        false
    }
}

/// A registered, ready link of [`ALIAS`] in the claim table: its number, the
/// ticket of its attempt and the status it publishes.
fn ready_link(
    f: &Fixture,
) -> (
    u64,
    crate::peer_facade::alias::LinkTicket,
    orch_domain::RemoteStatus,
) {
    let aliases = &f.runs.aliases;
    let config = orch_domain::RemoteConfig {
        alias: ALIAS.into(),
        addr: "127.0.0.1:7690".into(),
        added_at: "2026-12-09T00:00:00Z".into(),
    };
    aliases.added(&config);
    let number = aliases.number(ALIAS);
    let ticket = aliases.link_begin(&config, number).expect("registered");
    let status = orch_domain::RemoteStatus {
        alias: ALIAS.into(),
        addr: config.addr,
        online: true,
        last_seen: None,
        last_error: None,
        peer_name: None,
        instance_id: Some(INSTANCE.into()),
        os: None,
        agents: Vec::new(),
        peer_version: None,
        link_state: orch_domain::LinkState::Online,
        next_retry_at: None,
        attempts: 0,
    };
    aliases.link_ready(&ticket, &status);
    (number, ticket, status)
}

/// s19 B1: the claim phase runs after its caller's last look at the link. A
/// failed save of that link before the phase takes its pin admits no claim.
#[tokio::test]
async fn a_status_save_failing_before_the_queued_claim_phase_runs_claims_nothing() {
    let f = fixture().await;
    let task = f.seed("tsk_unsaved", |_| {}).await;
    let aliases = &f.runs.aliases;
    let (number, ticket, status) = ready_link(&f);
    let claim = || {
        let input = f.input(&task, "run_unsaved", "unsaved");
        f.runs
            .claim(
                f.submit("run_unsaved"),
                number,
                INSTANCE.into(),
                Box::new(move |unit, session| reserve_remote_start(unit, session, input)),
            )
            .expect("peer phase")
    };
    let before = f.durable().await;

    // The test runtime has one thread: the phase is retained and has not run.
    assert!(aliases.unchanged(ALIAS, number), "the caller's last look");
    let queued = claim();
    aliases.link_unsaved(&ticket);
    let phase = queued.wait().await.expect("peer result");

    assert!(
        matches!(phase.as_ref(), Ok(Phase::Claimed(Claimed::LinkRefused(_)))),
        "{phase:?}"
    );
    assert_eq!(f.link.calls(), Vec::<String>::new(), "no pin or Submit");
    assert_eq!(f.durable().await, before, "no lease or run");
    assert_eq!(
        runtime::test_support::retained(&f.runs, ALIAS, "run_unsaved"),
        (false, false, false)
    );

    // The same link saves again and the same key may be claimed.
    aliases.link_ready(&ticket, &status);
    let phase = claim().wait().await.expect("peer result");
    assert!(
        matches!(phase.as_ref(), Ok(Phase::Claimed(Claimed::Created(_)))),
        "{phase:?}"
    );
    assert_eq!(f.link.calls(), ["pin:run_unsaved", "submit:run_unsaved"]);
    f.runs.shutdown().await;
}

/// The same failure after the claim entered and before its pin: the launch's
/// final admission reads the clock between the two.
#[tokio::test]
async fn a_status_save_failing_between_claim_entry_and_pin_claims_nothing() {
    use joined_controls::Row;

    let f = fixture().await;
    f.seed("tsk_e709", |_| {}).await;
    let (number, ticket, _status) = ready_link(&f);
    assert_eq!(number, 1, "the shared claim helper presents 0");
    let before = f.durable().await;
    let armed = Arc::new(Mutex::new(None));
    let fail = armed.clone();
    let now = std::time::Instant::now();
    let controls = Arc::new(joined_controls::Controls::new(move || {
        if let Some((aliases, ticket)) = fail.lock().expect("armed failure").take() {
            let aliases: Arc<crate::peer_facade::alias::AliasTable> = aliases;
            aliases.link_unsaved(&ticket);
        }
        now
    }));
    controls.step(joined_controls::Book::activate);
    let launch = Arc::new(
        Launch::open(controls.clone(), Origin::Owner, Row::Off).expect("owner launch while Off"),
    );
    *armed.lock().expect("armed failure") = Some((f.runs.aliases.clone(), ticket));
    let phase = f
        .runs
        .claim_gated(
            f.submit("run_e709"),
            number,
            INSTANCE.into(),
            Box::new(|_, _| panic!("a withdrawn link must never enter the writer")),
            Some(Arc::new(runtime::Gate {
                launch: launch.clone(),
                acceptance: f.link.clone(),
                exhausted: Mutex::default(),
            })),
        )
        .expect("peer phase")
        .wait()
        .await
        .expect("peer result");

    assert!(armed.lock().expect("armed failure").is_none(), "it fired");
    assert!(
        matches!(phase.as_ref(), Ok(Phase::Claimed(Claimed::LinkRefused(_)))),
        "{phase:?}"
    );
    assert_eq!(f.link.calls(), Vec::<String>::new(), "no pin or Submit");
    assert_eq!(f.durable().await, before, "no lease or run");
    assert_eq!(
        runtime::test_support::retained(&f.runs, ALIAS, "run_e709"),
        (false, false, false)
    );
    assert_eq!(launch.release(), joined_controls::LaunchSample::default());
    f.runs.shutdown().await;
}

fn e709_controls() -> (Arc<joined_controls::Controls>, std::time::Instant) {
    let now = std::time::Instant::now();
    let controls = Arc::new(joined_controls::Controls::new(move || now));
    controls.step(joined_controls::Book::activate);
    (controls, now)
}

fn e709_claim(f: &Fixture, launch: Arc<Launch>, body: runtime::ClaimBody) -> runtime::Job {
    f.runs
        .claim_gated(
            f.submit("run_e709"),
            0,
            INSTANCE.into(),
            body,
            Some(Arc::new(runtime::Gate {
                launch,
                acceptance: f.link.clone(),
                exhausted: Mutex::default(),
            })),
        )
        .expect("peer phase")
}

#[tokio::test]
async fn e709_final_admission_refusals_leave_no_pin_or_seat() {
    use joined_controls::{Book, LaunchSample, LineEnd, Row};

    for case in [
        "wrong",
        "ended",
        "interrupted",
        "automatic",
        "unreadable",
        "stop",
        "loss",
    ] {
        let f = fixture().await;
        f.seed("tsk_e709", |_| {}).await;
        let before = f.durable().await;
        let (controls, now) = e709_controls();
        let batch = controls.step(Book::register_batch).expect("batch");
        let (origin, row, expected) = match case {
            "wrong" => (
                Origin::Batch(batch + 1),
                Row::Off,
                joined_controls::Refusal::Interrupted,
            ),
            "ended" => {
                controls.step(|book, seen| book.release_batch(batch, seen));
                (
                    Origin::Batch(batch),
                    Row::Off,
                    joined_controls::Refusal::Interrupted,
                )
            }
            "interrupted" => (
                Origin::Batch(batch),
                Row::Off,
                joined_controls::Refusal::Interrupted,
            ),
            "automatic" => (
                Origin::Automatic,
                Row::Off,
                joined_controls::Refusal::SwitchedOff,
            ),
            "unreadable" => (
                Origin::Owner,
                Row::Unreadable,
                joined_controls::Refusal::Unreadable,
            ),
            "stop" => (
                Origin::Batch(batch),
                Row::Off,
                joined_controls::Refusal::ShuttingDown,
            ),
            "loss" => (
                Origin::Owner,
                Row::Off,
                joined_controls::Refusal::OwnershipLost,
            ),
            _ => unreachable!("unknown refusal {case}"),
        };
        let launch = Arc::new(Launch::open(controls.clone(), origin, row).expect("launch"));
        match case {
            "interrupted" => {
                controls.step(|book, seen| book.stop_watching(launch.request(), seen));
            }
            "stop" => assert!(controls.fences().publish_stop(now)),
            "loss" => controls.fences().publish_loss(),
            _ => {}
        }
        let phase = e709_claim(
            &f,
            launch.clone(),
            Box::new(|_, _| panic!("a refused admission must never enter the writer")),
        )
        .wait()
        .await
        .expect("peer result");
        assert!(
            matches!(phase.as_ref(), Ok(Phase::Claimed(Claimed::Controlled(reason))) if *reason == expected),
            "{case}: {phase:?}"
        );
        assert_eq!(
            f.link.preflights.load(std::sync::atomic::Ordering::Acquire),
            1,
            "{case}"
        );
        assert!(f.link.calls().is_empty(), "{case}");
        assert!(
            f.link.pinned.lock().expect("retained pins").is_empty(),
            "{case}"
        );
        assert_eq!(
            runtime::test_support::retained(&f.runs, ALIAS, "run_e709"),
            (false, false, false),
            "{case}"
        );
        assert_eq!(f.durable().await, before, "{case}");
        assert_eq!(launch.release(), LaunchSample::default(), "{case}");
        controls.fences().publish_stop(now);
        assert_eq!(
            controls.step(|book, seen| book.lines(false, seen)).seats,
            Some(LineEnd::Done),
            "{case}"
        );
        f.runs.shutdown().await;
    }
}

#[tokio::test]
async fn e709_pin_refusal_releases_the_claiming_mark_and_settles_the_admitted_seat() {
    use joined_controls::{Book, Certainty, LaunchSample, LineEnd, Row};

    let f = fixture().await;
    f.seed("tsk_e709", |_| {}).await;
    let before = f.durable().await;
    let (controls, now) = e709_controls();
    let batch = controls.step(Book::register_batch).expect("live batch");
    let launch =
        Arc::new(Launch::open(controls.clone(), Origin::Batch(batch), Row::Off).expect("launch"));
    *f.link.pin_launch.lock().expect("launch witness") = Some(launch.clone());
    f.link
        .refuse_pin
        .store(true, std::sync::atomic::Ordering::Release);
    let phase = e709_claim(
        &f,
        launch.clone(),
        Box::new(|_, _| panic!("a refused pin must never enter the writer")),
    )
    .wait()
    .await
    .expect("peer result");
    assert!(
        matches!(phase.as_ref(), Ok(Phase::Claimed(Claimed::LinkRefused(reason))) if reason.contains("link unavailable")),
        "{phase:?}"
    );
    assert_eq!(f.link.calls(), ["pin:run_e709"]);
    assert!(f.link.pinned.lock().expect("retained pins").is_empty());
    assert_eq!(
        runtime::test_support::retained(&f.runs, ALIAS, "run_e709"),
        (false, false, false)
    );
    assert_eq!(f.durable().await, before);
    let sample = launch.release();
    assert_eq!(sample, LaunchSample::default());
    assert_eq!(
        sample.certainty(Certainty::NotExecuted),
        Certainty::NotExecuted
    );
    controls.step(|book, seen| book.release_batch(batch, seen));
    controls
        .step(Book::register_batch)
        .expect("the old batch no longer holds a seat");
    assert!(controls.fences().publish_stop(now));
    assert_eq!(
        controls.step(|book, seen| book.lines(false, seen)).seats,
        Some(LineEnd::Done)
    );
    f.runs.shutdown().await;
}

#[tokio::test]
async fn e709_stop_after_admission_keeps_the_committed_claim_without_submit() {
    use joined_controls::{Book, Certainty, DRAIN_BOUND, LineEnd, Row};
    use std::time::{Duration, Instant};

    for (elapsed, at_cut) in [
        (DRAIN_BOUND - Duration::from_millis(1), false),
        (DRAIN_BOUND, true),
    ] {
        let f = fixture().await;
        let task = f.seed("tsk_e709", |_| {}).await;
        let t0 = Instant::now();
        let clock = Arc::new(Mutex::new(t0));
        let read_clock = clock.clone();
        let controls = Arc::new(joined_controls::Controls::new(move || {
            *read_clock.lock().expect("read the Stop test clock")
        }));
        controls.step(Book::activate);
        let launch = Arc::new(
            Launch::open(controls.clone(), Origin::Owner, Row::Off)
                .expect("owner launch while Off"),
        );
        let input = f.input(&task, "run_e709", "e709-stop");
        let stop = controls.clone();
        let phase = e709_claim(
            &f,
            launch.clone(),
            Box::new(move |u, session| {
                let claim = reserve_remote_start(u, session, input)?;
                assert!(matches!(claim, Claimed::Created(_)));
                assert!(stop.fences().publish_stop(t0));
                // Settlement and both Submit permissions see the same time.
                *clock.lock().expect("advance the Stop test clock") = t0 + elapsed;
                Ok(claim)
            }),
        )
        .wait()
        .await
        .expect("peer result");

        let (lease, seat) = if at_cut {
            let Err(runtime::Error::Unsent { lease, reason }) = phase.as_ref() else {
                panic!("expected Unsent at the cut: {phase:?}");
            };
            assert_eq!(reason, "the start's second permission was refused");
            assert_eq!(f.link.calls(), ["pin:run_e709"]);
            assert!(f.link.sent.lock().expect("accepted Submits").is_empty());
            assert_eq!(
                runtime::test_support::retained(&f.runs, ALIAS, "run_e709"),
                (false, true, false)
            );
            // An open seat has no Book line at the cut and is reported as missed.
            (lease.as_ref(), None)
        } else {
            let made = created(&phase);
            assert_eq!(f.link.calls(), ["pin:run_e709", "submit:run_e709"]);
            let sent = f.link.sent.lock().expect("accepted Submits");
            assert_eq!(sent.len(), 1);
            assert_eq!(sent[0].exec_key, "run_e709");
            assert_eq!(
                runtime::test_support::retained(&f.runs, ALIAS, "run_e709"),
                (true, true, false)
            );
            (&made.lease, Some(LineEnd::Done))
        };
        assert_eq!(lease.run, "run_e709");
        let durable = f.durable().await;
        assert_eq!(durable.leases.as_slice(), std::slice::from_ref(lease));
        assert!(matches!(
            durable.reservations.as_slice(),
            [PeerDiscovery::Uncertain(row)] if row.execution_key == "run_e709" && &row.lease == lease
        ));
        assert!(matches!(f.key("e709-stop").await, KeyCheck::Replay(run) if run == "run_e709"));
        let sample = launch.release();
        assert_eq!(sample.certainty(Certainty::NotExecuted), Certainty::Unknown);
        assert!(
            sample.runs.is_empty(),
            "Stop samples the effect before settlement"
        );
        assert_eq!(
            controls.step(|book, seen| book.lines(false, seen)).seats,
            seat
        );
        f.runs.shutdown().await;
    }
}

#[tokio::test]
async fn one_transaction_binds_task_run_lease_key_and_reservation_with_no_agent_row() {
    let f = fixture().await;
    let task = f.seed("tsk_a", |_| {}).await;
    let phase = f.claim(f.input(&task, "run_a", "key-a")).await;
    let made = created(&phase);
    // Return values are not evidence: read the committed state.
    let stored = f.task("tsk_a").await;
    let Entity::Task(stored_task) = &stored.entity else {
        panic!()
    };
    assert_eq!(stored_task.status, TaskStatus::InProgress);
    assert_eq!(stored_task.assignee.as_deref(), Some(REMOTE));
    assert_eq!(stored_task.attempts, 1);
    assert_eq!(stored, made.task);
    let view = f.storage.read(caller()).await.unwrap();
    let Some(Record {
        entity: Entity::Run(run),
        ..
    }) = view.get(EntityKind::Run, "run_a").await.unwrap()
    else {
        panic!("run")
    };
    assert_eq!(run.status, orch_domain::RunStatus::Preparing);
    assert_eq!(run.agent_id, REMOTE);
    assert_eq!(run.attempt, 1);
    assert_eq!(run.workspace_path, "remote:worker");
    assert_eq!(run.prompt, "prompt for run_a");
    let lease = view.read_lease("tsk_a").await.unwrap().unwrap();
    assert_eq!(
        (lease.agent.as_str(), lease.run.as_str()),
        (REMOTE, "run_a")
    );
    assert_eq!(lease, made.lease);
    let discovery = view.read_peer_discovery().await.unwrap();
    let [PeerDiscovery::Uncertain(reservation)] = discovery.as_slice() else {
        panic!("one original reservation, not yet bound: {discovery:?}")
    };
    assert_eq!(reservation, &made.reservation);
    assert_eq!(reservation.lease, lease);
    assert_eq!(reservation.session, f.session.sequence);
    assert_eq!(
        (
            reservation.controller_id.as_str(),
            reservation.alias.as_str(),
            reservation.execution_key.as_str()
        ),
        (CONTROLLER, ALIAS, "run_a")
    );
    assert!(matches!(f.key("key-a").await, KeyCheck::Replay(r) if r == "run_a"));
    assert_eq!(f.agents().await, 0, "the projection is never stored");
    // Pin before the commit, the one Submit after it, to the worker agent id.
    assert_eq!(f.link.calls(), ["pin:run_a", "submit:run_a"]);
    {
        let sent = f.link.sent.lock().unwrap();
        assert_eq!(sent.len(), 1);
        assert_eq!(
            (sent[0].alias.as_str(), sent[0].agent_id.as_str()),
            (ALIAS, "w-agent")
        );
    }
    // Stream custody is retained with the runtime for the later phases.
    f.link.send("run_a", RemoteRunEvent::Unknown);
    assert!(matches!(
        f.runs.next(ALIAS, "run_a").await.unwrap(),
        Some(RemoteRunEvent::Unknown)
    ));
}

#[tokio::test]
async fn the_claim_commits_while_the_link_is_pinned_ahead_of_it() {
    // The pin is recorded before the claim's transaction can run: a task whose
    // claim is refused still shows the pin first and no submit.
    let f = fixture().await;
    let task = f.seed("tsk_a", |t| t.status = TaskStatus::Done).await;
    let phase = f.claim(f.input(&task, "run_a", "key-a")).await;
    assert_eq!(refused(&phase), &Refusal::TaskUnavailable);
    assert_eq!(f.link.calls(), ["pin:run_a"]);
}

#[tokio::test]
async fn every_refusal_returns_before_a_write_and_leaves_no_trace() {
    let f = fixture().await;
    // A stored local Agent already owns the projected ID.
    f.storage
        .transaction(caller(), Lane::Entities, |u| {
            let mut agent = orch_core::test_support::make_agent();
            agent.id = "other@worker".into();
            u.create(Entity::Agent(Box::new(agent)))
        })
        .await
        .unwrap();
    let local = f.seed("tsk_local", |_| {}).await;
    let approval = f
        .seed("tsk_approval", |t| {
            t.labels = vec![orch_domain::AWAITING_APPROVAL_LABEL.into()]
        })
        .await;
    let not_due = f
        .seed("tsk_wait", |t| {
            t.status = TaskStatus::Retrying;
            t.attempts = 1;
        })
        .await;
    f.storage
        .transaction(caller(), Lane::Entities, |u| {
            u.put_retry(&orch_core::store::retries::Retry {
                task: "tsk_wait".into(),
                attempt: 1,
                due_at: 9_999_999,
                error: "later".into(),
            })
        })
        .await
        .unwrap();
    let before = f.durable().await;
    let before_agents = before.agents;

    // Local ID collision: the claim names an ID a stored Agent holds.
    let mut collide = f.input(&local, "run_local", "k-local");
    collide.selection.agent_id = "other@worker".into();
    collide.projection.id = "other@worker".into();
    assert_eq!(refused(&f.claim(collide).await), &Refusal::LocalCollision);
    // A projection that differs from the named ID is the same refusal.
    let mut mismatch = f.input(&local, "run_mismatch", "k-mismatch");
    mismatch.projection.id = "someone-else@worker".into();
    assert_eq!(refused(&f.claim(mismatch).await), &Refusal::LocalCollision);
    // Approval hold.
    let held = f.input(&approval, "run_approval", "k-approval");
    let phase = f.claim(held).await;
    if !matches!(refused(&phase), Refusal::TaskUnavailable) {
        panic!("approval must refuse: {phase:?}")
    }
    // Retry not yet due.
    let phase = f.claim(f.input(&not_due, "run_wait", "k-wait")).await;
    assert!(matches!(
        refused(&phase),
        Refusal::RetryNotDue { due_at: 9_999_999 }
    ));
    // A capability label the projection lacks.
    let capable = f
        .seed("tsk_cap", |t| t.labels = vec!["cap:gpu".into()])
        .await;
    assert_eq!(
        refused(&f.claim(f.input(&capable, "run_cap", "k-cap")).await),
        &Refusal::AgentUnavailable
    );
    let after = f.durable().await;
    assert_eq!(after.agents, before_agents);
    // Only the three new tasks differ; nothing the refused claims could write.
    assert_eq!(after.runs, before.runs);
    assert_eq!(after.leases, before.leases);
    assert_eq!(after.reservations.len(), 0);
    for key in ["k-local", "k-mismatch", "k-approval", "k-wait", "k-cap"] {
        assert!(matches!(f.key(key).await, KeyCheck::New), "{key}");
    }
    assert_eq!(f.link.count("submit"), 0);
    let wait = f.task("tsk_wait").await;
    assert_eq!(wait, not_due);
}

#[tokio::test]
async fn a_stale_task_revision_rolls_the_whole_claim_back() {
    let f = fixture().await;
    let task = f.seed("tsk_a", |_| {}).await;
    let revision = task.revision;
    // Another writer moves the task after the selection read it.
    f.storage
        .transaction(caller(), Lane::Entities, move |u| {
            let mut next = orch_core::test_support::make_task();
            next.id = "tsk_a".into();
            next.title = "edited".into();
            next.workspace_mode = Some(orch_domain::WorkspaceMode::Shared);
            u.update(Entity::Task(Box::new(next)), revision)
        })
        .await
        .unwrap();
    let before = f.durable().await;
    let phase = f.claim(f.input(&task, "run_a", "key-a")).await;
    assert!(
        matches!(
            phase.as_ref(),
            Err(runtime::Error::Store(StoreError::StaleRevision { .. }))
        ),
        "{phase:?}"
    );
    assert_eq!(f.durable().await, before);
    assert!(matches!(f.key("key-a").await, KeyCheck::New));
    assert_eq!(f.link.count("submit"), 0);
}

#[tokio::test]
async fn scope_dependency_goal_and_run_cap_are_decided_in_the_claim() {
    let f = fixture().await;
    // The first claim takes scope `src/**`; a second task overlapping it
    // changes nothing about the Task or Agent revisions the selection read.
    let first = f
        .seed("tsk_1", |t| t.scope = Some(vec!["src/**".into()]))
        .await;
    assert!(matches!(
        created(&f.claim(f.input(&first, "run_1", "k1")).await),
        Created { .. }
    ));
    let second = f
        .seed("tsk_2", |t| t.scope = Some(vec!["src/lib/**".into()]))
        .await;
    let before = f.durable().await;
    assert_eq!(
        refused(&f.claim(f.input(&second, "run_2", "k2")).await),
        &Refusal::TaskUnavailable
    );
    let dependent = f
        .seed("tsk_3", |t| t.depends_on = vec!["tsk_1".into()])
        .await;
    assert_eq!(
        refused(&f.claim(f.input(&dependent, "run_3", "k3")).await),
        &Refusal::TaskUnavailable
    );
    let paused = f
        .seed("tsk_4", |t| t.goal_id = Some("goal_paused".into()))
        .await;
    f.storage
        .transaction(caller(), Lane::Entities, |u| {
            u.create(Entity::Goal(Box::new(orch_domain::Goal {
                id: "goal_paused".into(),
                title: "paused".into(),
                description: String::new(),
                status: orch_domain::GoalStatus::Paused,
                assignee: None,
                created_at: "2026-12-09T00:00:00Z".into(),
                updated_at: None,
            })))
        })
        .await
        .unwrap();
    assert_eq!(
        refused(&f.claim(f.input(&paused, "run_4", "k4")).await),
        &Refusal::TaskUnavailable
    );
    // The owner's run cap is on local runs (T21-O1). At zero a remote claim still
    // gets as far as the one lease a remote agent holds, and once that agent is
    // free the claim is made.
    f.storage
        .transaction(caller(), Lane::Entities, |u| {
            u.create(Entity::Config(orch_core::store::ConfigEntry {
                key: "run_cap".into(),
                value: "0".into(),
            }))
        })
        .await
        .unwrap();
    let capped = f.seed("tsk_5", |_| {}).await;
    let phase = f.claim(f.input(&capped, "run_5", "k5")).await;
    assert!(matches!(refused(&phase), Refusal::Held(_)));
    let after = f.durable().await;
    assert_eq!(after.leases, before.leases);
    assert_eq!(after.runs, before.runs);
    assert_eq!(after.reservations.len(), 1);
    assert_eq!(f.link.count("submit"), 1);
    for key in ["k2", "k3", "k4", "k5"] {
        assert!(matches!(f.key(key).await, KeyCheck::New), "{key}");
    }
    f.storage
        .transaction(caller(), Lane::Entities, |u| {
            let lease = u.get_lease("tsk_1")?.unwrap();
            u.release_lease("tsk_1", &lease.lineage, lease.epoch)?;
            Ok(())
        })
        .await
        .unwrap();
    created(&f.claim(f.input(&capped, "run_5", "k5")).await);
    assert_eq!(f.link.count("submit"), 2);
    assert_eq!(f.agents().await, 0);
}

/// A held peer's run takes no local place in the stored scheduler either
/// (T21-O1). No agent row names the peer's agent: the claim's own peer
/// association does, also after a local row is stored under that ID.
#[tokio::test]
async fn a_held_peers_run_leaves_the_stored_scheduler_its_local_place() {
    use crate::scheduler::{
        LegacyScheduler,
        stored::{AdmissionPolicy, ClaimAttempt, Provider},
    };
    use orch_core::{scheduler::Request as Asked, test_support::FixedClock};

    let f = fixture().await;
    let sent = f.seed("tsk_remote", |_| {}).await;
    created(&f.claim(f.input(&sent, "run_remote", "k-remote")).await);
    f.storage
        .transaction(caller(), Lane::Entities, |u| {
            for id in [REMOTE, "local-1", "local-2"] {
                let mut agent = orch_core::test_support::make_agent();
                agent.id = id.into();
                agent.name = format!("row-{id}");
                agent.adapter = "shell".into();
                agent.status = orch_domain::AgentStatus::Idle;
                agent.current_task = None;
                u.create(Entity::Agent(Box::new(agent)))?;
            }
            u.create(Entity::Config(orch_core::store::ConfigEntry {
                key: "run_cap".into(),
                value: "1".into(),
            }))
        })
        .await
        .unwrap();
    f.seed("tsk_local", |_| {}).await;
    f.seed("tsk_next", |_| {}).await;
    let desk = Provider::bind(f.storage.as_ref(), caller(), AdmissionPolicy::new()).expect("owner");
    let choose = || desk.select(LegacyScheduler, 2, Asked::Tick, 1_000);
    let selection = choose()
        .await
        .unwrap()
        .expect("the one local place is free");
    let claimed = desk
        .claim(
            selection,
            caller(),
            "run_local".into(),
            Arc::new(FixedClock::at(1_000)),
        )
        .await
        .unwrap();
    assert!(
        matches!(claimed, ClaimAttempt::Claimed { .. }),
        "{claimed:?}"
    );
    assert!(
        choose().await.unwrap().is_none(),
        "the local place is taken"
    );
    // Both leases, read from storage. Not through `durable()`: it also reads
    // peer discovery, which refuses while the local run's lease is preparing.
    let mut held: Vec<String> = f
        .storage
        .read(caller())
        .await
        .unwrap()
        .read_leases()
        .await
        .unwrap()
        .into_iter()
        .map(|lease| lease.run)
        .collect();
    held.sort();
    assert_eq!(held, ["run_local", "run_remote"]);
}

/// Whether a limit of one is full when its only lease is for a peer's agent that
/// the store holds no row of, with or without the peer association the outbound
/// claim writes beside the lease (#1377). Storage writes only: nothing is sent.
async fn full_with_a_sent_lease(associated: bool) -> bool {
    use orch_core::store::leases::{
        ClaimOutcome, NewLease,
        restart::{PeerReservation, ReservationOutcome},
    };

    let f = fixture_open(None).await;
    let session = f.session.clone();
    f.storage
        .transaction(caller(), Lane::Claims, move |unit| {
            unit.create(Entity::Config(orch_core::store::ConfigEntry {
                key: crate::run_cap::KEY.into(),
                value: "1".into(),
            }))?;
            unit.create(Entity::Task(Box::new(Task {
                id: "tsk_sent".into(),
                status: TaskStatus::InProgress,
                ..orch_core::test_support::make_task()
            })))?;
            unit.create(Entity::Run(Box::new(orch_domain::Run {
                id: "run_sent".into(),
                task_id: "tsk_sent".into(),
                agent_id: REMOTE.into(),
                status: orch_domain::RunStatus::Running,
                ..orch_core::test_support::make_run()
            })))?;
            let new = NewLease {
                task: "tsk_sent".into(),
                agent: REMOTE.into(),
                run: "run_sent".into(),
            };
            let ClaimOutcome::Granted(lease) = unit.claim_lease(&new, 0)? else {
                panic!("the peer's claim was refused");
            };
            if associated {
                let reservation = PeerReservation {
                    lease,
                    session: session.sequence,
                    controller_id: CONTROLLER.into(),
                    alias: ALIAS.into(),
                    execution_key: "run_sent".into(),
                };
                let outcome = unit.reserve_peer(&session, &reservation)?;
                assert_eq!(outcome, ReservationOutcome::Created);
            }
            assert!(unit.get(EntityKind::Agent, REMOTE)?.is_none());
            crate::run_cap::full_on_writer(unit)
        })
        .await
        .expect("the limit is read")
}

#[tokio::test]
async fn a_peers_lease_with_no_agent_row_does_not_fill_the_limit() {
    assert!(!full_with_a_sent_lease(true).await);
}

#[tokio::test]
async fn the_same_lease_without_its_association_fills_the_limit() {
    assert!(full_with_a_sent_lease(false).await);
}

#[tokio::test]
async fn concurrent_claims_for_one_remote_id_admit_exactly_one() {
    let f = Arc::new(fixture().await);
    let mut jobs = Vec::new();
    for n in 0..4 {
        let task = f.seed(&format!("tsk_{n}"), |_| {}).await;
        let f = f.clone();
        jobs.push(tokio::spawn(async move {
            let phase = f
                .claim(f.input(&task, &format!("run_{n}"), &format!("key-{n}")))
                .await;
            matches!(phase.as_ref(), Ok(Phase::Claimed(Claimed::Created(_))))
        }));
    }
    let mut winners = 0;
    for job in jobs {
        winners += usize::from(job.await.unwrap());
    }
    assert_eq!(winners, 1, "one active lease per remote agent");
    assert_eq!(f.link.count("submit"), 1);
    let durable = f.durable().await;
    assert_eq!(durable.leases.len(), 1);
    assert_eq!(durable.runs.len(), 1);
    assert_eq!(durable.reservations.len(), 1);
    assert_eq!(durable.agents, 0);
    let in_progress = durable
        .tasks
        .iter()
        .filter(|row| matches!(&row.entity, Entity::Task(t) if t.status == TaskStatus::InProgress))
        .count();
    assert_eq!(in_progress, 1, "losers are untouched");
    // The same remote agent is free again only after its lease is released.
    let held = f.seed("tsk_after", |_| {}).await;
    let phase = f.claim(f.input(&held, "run_after", "key-after")).await;
    assert!(matches!(refused(&phase), Refusal::Held(_)));
}

#[tokio::test]
async fn a_refused_link_pin_precedes_the_commit_and_holds_nothing() {
    let f = fixture().await;
    let task = f.seed("tsk_a", |_| {}).await;
    let before = f.durable().await;
    f.link
        .refuse_pin
        .store(true, std::sync::atomic::Ordering::Release);
    let phase = f.claim(f.input(&task, "run_a", "key-a")).await;
    assert!(
        matches!(phase.as_ref(), Ok(Phase::Claimed(Claimed::LinkRefused(_)))),
        "{phase:?}"
    );
    assert_eq!(f.link.calls(), ["pin:run_a"]);
    assert_eq!(f.durable().await, before);
    assert!(matches!(f.key("key-a").await, KeyCheck::New));
}

/// An observed record: the projection and the instance its record declares.
fn observed(agent: Agent, instance: Option<&str>) -> (Agent, Option<String>) {
    (agent, instance.map(str::to_owned))
}

#[test]
fn a_replacement_instance_with_identical_projection_fails_the_recheck() {
    let task = orch_core::test_support::make_task();
    let selected = projection();
    let (agent, instance) = select(
        &[observed(selected.clone(), Some("instance-a"))],
        &task,
        REMOTE,
    )
    .unwrap();
    assert_eq!((&agent, instance.as_str()), (&selected, "instance-a"));
    // The same instance, and the same record read again, still holds.
    assert!(still_selected(
        &[observed(selected.clone(), Some("instance-a"))],
        &task,
        &selected,
        "instance-a"
    ));
    // Same ID, name, availability and eligibility, but another instance.
    assert!(!still_selected(
        &[observed(selected.clone(), Some("instance-b"))],
        &task,
        &selected,
        "instance-a"
    ));
    // A record with no declared instance is neither selectable nor kept.
    assert!(!still_selected(
        &[observed(selected.clone(), None)],
        &task,
        &selected,
        "instance-a"
    ));
    assert!(matches!(
        select(&[observed(selected.clone(), None)], &task, REMOTE),
        Err(Blocked::Unavailable)
    ));
    assert!(matches!(
        select(&[observed(selected, Some("instance-a"))], &task, "nobody"),
        Err(Blocked::Unavailable)
    ));
}

#[test]
fn the_selected_projection_must_stay_unique_online_and_eligible() {
    let task = orch_core::test_support::make_task();
    let selected = projection();
    let held = [observed(selected.clone(), Some("a"))];
    let mut twin = selected.clone();
    twin.name = "Other@worker".into();
    assert!(!still_selected(
        &[held[0].clone(), observed(twin, Some("a"))],
        &task,
        &selected,
        "a"
    ));
    let mut offline = selected.clone();
    offline.remote = Some(orch_domain::RemoteRef {
        alias: ALIAS.into(),
        online: false,
    });
    assert!(!still_selected(
        &[observed(offline, Some("a"))],
        &task,
        &selected,
        "a"
    ));
    assert!(still_selected(&held, &task, &selected, "a"));
}

#[tokio::test]
async fn a_worker_replaced_between_selection_and_pin_refuses_before_any_durable_effect() {
    let f = fixture().await;
    let task = f.seed("tsk_a", |_| {}).await;
    let before = f.durable().await;
    // Selected under instance 1; instance 2 holds the alias at the pin.
    f.link.replace_worker();
    let phase = f
        .claim_for(INSTANCE, f.input(&task, "run_a", "key-a"))
        .await;
    assert!(
        matches!(phase.as_ref(), Ok(Phase::Claimed(Claimed::LinkRefused(_)))),
        "{phase:?}"
    );
    assert_eq!(f.link.calls(), ["pin:run_a"]);
    assert_eq!(f.link.count("submit"), 0);
    assert!(f.link.pinned.lock().unwrap().is_empty());
    assert_eq!(f.durable().await, before);
    assert!(matches!(f.key("key-a").await, KeyCheck::New));
    // Nothing was tombstoned: the replacement, selected afresh, claims the key.
    let task = f.task("tsk_a").await;
    let phase = f
        .claim_for("worker-instance-2", f.input(&task, "run_a", "key-a"))
        .await;
    created(&phase);
    assert_eq!(f.link.count("submit"), 1);
}

#[tokio::test]
async fn the_selected_instance_on_the_link_pins_once_and_submits_to_it() {
    let f = fixture().await;
    let task = f.seed("tsk_a", |_| {}).await;
    let phase = f.claim(f.input(&task, "run_a", "key-a")).await;
    created(&phase);
    assert_eq!(f.link.calls(), ["pin:run_a", "submit:run_a"]);
    assert_eq!(f.link.sent.lock().unwrap().len(), 1);
    assert_eq!(f.durable().await.leases.len(), 1);
}

#[tokio::test]
async fn an_unknown_commit_never_submits_and_a_rolled_back_one_leaves_nothing() {
    let f = fixture().await;
    let task = f.seed("tsk_a", |_| {}).await;
    f.faults.arm(CommitFault::RolledBackUnknown).unwrap();
    let before = f.durable().await;
    let phase = f.claim(f.input(&task, "run_a", "key-a")).await;
    assert!(
        matches!(phase.as_ref(), Err(runtime::Error::Store(_))),
        "{phase:?}"
    );
    assert_eq!(f.durable().await, before, "rolled back: nothing remains");
    assert_eq!(f.link.calls(), ["pin:run_a"]);

    let task = f.task("tsk_a").await;
    f.faults.arm(CommitFault::CommittedUnknown).unwrap();
    let phase = f.claim(f.input(&task, "run_b", "key-b")).await;
    assert!(
        matches!(phase.as_ref(), Err(runtime::Error::Store(_))),
        "{phase:?}"
    );
    // The commit happened but was never confirmed: the claim stays held and
    // is discovered as an uncertain original; no Submit is ever sent for it.
    assert_eq!(f.link.count("submit"), 0);
    let durable = f.durable().await;
    assert_eq!(durable.leases.len(), 1);
    assert_eq!(durable.reservations.len(), 1);
    assert_eq!(durable.agents, 0);
    assert!(matches!(f.key("key-b").await, KeyCheck::Replay(r) if r == "run_b"));
    // The legacy entry for that reservation also refuses to send.
    let reservation = match f
        .storage
        .read(caller())
        .await
        .unwrap()
        .read_peer_discovery()
        .await
        .unwrap()
        .as_slice()
    {
        [PeerDiscovery::Uncertain(r)] => r.clone(),
        other => panic!("{other:?}"),
    };
    assert!(matches!(
        f.runs
            .submit(reservation, 0, f.submit("run_b"))
            .unwrap()
            .wait()
            .await
            .unwrap()
            .as_ref(),
        Ok(Phase::Existing)
    ));
    assert_eq!(f.link.count("submit"), 0);
}

#[tokio::test]
async fn a_fenced_absent_claim_releases_only_its_key_and_pin_without_submitting() {
    let f = fixture().await;
    let first = f.seed("tsk_a", |_| {}).await;
    let second = f.seed("tsk_b", |_| {}).await;
    let mut first = f.input(&first, "run_a", "key-a");
    first.selection.agent_id = "held-agent@worker".into();
    first.projection.id = first.selection.agent_id.clone();
    let mut submit = f.submit("run_a");
    submit.agent_id = "held-agent".into();
    f.faults
        .arm(CommitFault::CommittedUnknown)
        .expect("inject the unknown commit with a row");
    let held = f
        .runs
        .claim(
            submit,
            f.runs.aliases.number(ALIAS),
            INSTANCE.into(),
            Box::new(move |unit, session| reserve_remote_start(unit, session, first)),
        )
        .expect("admit the first claim")
        .wait()
        .await
        .expect("receive the first outcome");
    assert!(matches!(held.as_ref(), Err(runtime::Error::Store(_))));
    assert_eq!(
        runtime::test_support::retained(&f.runs, ALIAS, "run_a"),
        (false, false, true)
    );
    let held_rows = f.durable().await;
    f.faults
        .arm(CommitFault::RolledBackUnknown)
        .expect("inject the unknown commit without a row");
    let absent = f.claim(f.input(&second, "run_b", "key-b")).await;
    assert!(matches!(absent.as_ref(), Err(runtime::Error::Store(_))));
    assert_eq!(f.durable().await, held_rows);
    assert_eq!(f.link.calls(), ["pin:run_a", "pin:run_b"]);
    assert_eq!(
        runtime::test_support::retained(&f.runs, ALIAS, "run_b"),
        (false, false, false)
    );
    assert_eq!(
        runtime::test_support::retained(&f.runs, ALIAS, "run_a"),
        (false, false, true)
    );
    assert_eq!(
        *f.link
            .released
            .lock()
            .expect("inspect selected pin releases"),
        [(ALIAS.into(), "run_b".into(), INSTANCE.into())]
    );

    let retried = f.claim(f.input(&second, "run_b", "key-b")).await;
    created(&retried);
    assert_eq!(
        f.link.calls(),
        ["pin:run_a", "pin:run_b", "pin:run_b", "submit:run_b"]
    );
}

#[tokio::test]
async fn a_replaced_link_or_failed_enqueue_after_commit_holds_the_claim_and_never_resends() {
    for replaced in [true, false] {
        let f = fixture().await;
        let task = f.seed("tsk_a", |_| {}).await;
        if replaced {
            // The worker behind the alias changes after the pin was captured.
            let input = f.input(&task, "run_a", "key-a");
            let run = input.selection.run_id.clone();
            let submit = f.submit(&run);
            let link = f.link.clone();
            let phase = f
                .runs
                .claim(
                    submit,
                    0,
                    INSTANCE.into(),
                    Box::new(move |unit, session| {
                        let claimed = reserve_remote_start(unit, session, input);
                        link.replace_worker();
                        claimed
                    }),
                )
                .unwrap()
                .wait()
                .await
                .unwrap();
            assert!(
                matches!(phase.as_ref(), Err(runtime::Error::Unsent { .. })),
                "{phase:?}"
            );
        } else {
            f.link
                .fail_submit
                .store(true, std::sync::atomic::Ordering::Release);
            let phase = f.claim(f.input(&task, "run_a", "key-a")).await;
            assert!(
                matches!(phase.as_ref(), Err(runtime::Error::Unsent { .. })),
                "{phase:?}"
            );
        }
        assert!(
            f.link.sent.lock().unwrap().is_empty(),
            "replaced={replaced}"
        );
        assert_eq!(f.link.calls(), ["pin:run_a", "submit:run_a"]);
        let durable = f.durable().await;
        assert_eq!(durable.leases.len(), 1);
        assert_eq!(
            durable.reservations.len(),
            1,
            "uncertain, held for recovery"
        );
        assert_eq!(durable.agents, 0);
        // Nothing may send it later: same key claim, legacy submit, same run.
        let reservation = match f
            .storage
            .read(caller())
            .await
            .unwrap()
            .read_peer_discovery()
            .await
            .unwrap()
            .as_slice()
        {
            [PeerDiscovery::Uncertain(r)] => r.clone(),
            other => panic!("{other:?}"),
        };
        assert!(matches!(
            f.runs
                .submit(reservation, 0, f.submit("run_a"))
                .unwrap()
                .wait()
                .await
                .unwrap()
                .as_ref(),
            Ok(Phase::Existing)
        ));
        assert!(
            f.runs
                .claim(
                    f.submit("run_a"),
                    0,
                    INSTANCE.into(),
                    Box::new(|_, _| unreachable!())
                )
                .is_err()
        );
        assert_eq!(f.link.count("submit"), 1);
    }
}

#[tokio::test]
async fn the_same_key_replays_and_another_body_conflicts_without_a_second_claim() {
    let f = fixture().await;
    let first = f.seed("tsk_a", |_| {}).await;
    created(&f.claim(f.input(&first, "run_a", "key-a")).await);
    let other = f.seed("tsk_b", |_| {}).await;
    let before = f.durable().await;
    // Same key, same body: a receipt, never another claim or Submit.
    let phase = f.claim(f.input(&other, "run_b", "key-a")).await;
    assert!(matches!(
        phase.as_ref(),
        Ok(Phase::Claimed(Claimed::Replay(Some(run)))) if run == "run_a"
    ));
    // Same key, different body.
    let mut changed = f.input(&other, "run_c", "key-a");
    changed.hash = crate::container::held_launch::request_hash(b"another body");
    let phase = f.claim(changed).await;
    assert!(matches!(
        phase.as_ref(),
        Ok(Phase::Claimed(Claimed::KeyConflict))
    ));
    assert_eq!(f.durable().await, before);
    assert_eq!(f.link.count("submit"), 1);
    assert_eq!(f.agents().await, 0);
}

/// The entry checks of `dispatch` against the fixture's real storage. `gate`
/// is the claim gate: refusing (recovery) or admitting, and recording that it
/// was asked.
async fn enter_with(
    f: &Fixture,
    caller: &Caller,
    key: &str,
    body: &[u8],
    gate: std::result::Result<(), Blocked>,
    asked: &std::sync::atomic::AtomicBool,
) -> Result<Entry<()>> {
    enter(
        f.storage.as_ref(),
        None,
        caller,
        &full(key),
        &crate::container::held_launch::request_hash(body),
        &orch_core::test_support::FixedClock::at(1_000),
        async {
            asked.store(true, std::sync::atomic::Ordering::Release);
            Ok(gate)
        },
    )
    .await
}

fn asked(flag: &std::sync::atomic::AtomicBool) -> bool {
    flag.load(std::sync::atomic::Ordering::Acquire)
}

#[tokio::test]
async fn a_stored_receipt_answers_while_recovery_blocks_every_fresh_key() {
    let f = fixture().await;
    let first = f.seed("tsk_a", |_| {}).await;
    created(&f.claim(f.input(&first, "run_a", "key-a")).await);
    let before = f.durable().await;
    let (pins, submits) = (f.link.count("pin"), f.link.count("submit"));
    // The restarted owner's gate refuses every new claim: the claim's lease is
    // unresolved. The gate is never even asked for a key that already ran.
    let gate = std::sync::atomic::AtomicBool::new(false);
    let entry = enter_with(
        &f,
        &caller(),
        "key-a",
        b"body",
        Err(Blocked::Recovery),
        &gate,
    )
    .await
    .unwrap();
    assert!(matches!(entry, Entry::Replay(Some(run)) if run == "run_a"));
    assert!(!asked(&gate));
    // The same key with another body is the conflict, not a block.
    let error = enter_with(
        &f,
        &caller(),
        "key-a",
        b"another",
        Err(Blocked::Recovery),
        &gate,
    )
    .await
    .err()
    .expect("a changed body is a conflict");
    assert!(matches!(
        error,
        Error(coordinator::Error::Start(start)) if matches!(*start, StartError::RequestKeyConflict)
    ));
    assert!(!asked(&gate));
    // A fresh key stays blocked, and the gate was the one that said so.
    let entry = enter_with(
        &f,
        &caller(),
        "key-b",
        b"body",
        Err(Blocked::Recovery),
        &gate,
    )
    .await
    .unwrap();
    assert!(matches!(entry, Entry::Blocked("recovery")));
    assert!(asked(&gate));
    // Nothing was claimed, pinned or sent by any of the three.
    assert_eq!(f.durable().await, before);
    assert_eq!(
        (f.link.count("pin"), f.link.count("submit")),
        (pins, submits)
    );
    assert!(matches!(f.key("key-b").await, KeyCheck::New));
    assert_eq!(f.agents().await, 0);
}

#[tokio::test]
async fn a_fresh_key_is_admitted_past_an_open_gate_without_a_write() {
    let f = fixture().await;
    let before = f.durable().await;
    let gate = std::sync::atomic::AtomicBool::new(false);
    let entry = enter_with(&f, &caller(), "key-a", b"body", Ok(()), &gate)
        .await
        .unwrap();
    assert!(matches!(entry, Entry::Admitted(())));
    assert!(asked(&gate));
    assert_eq!(f.durable().await, before);
    assert!(matches!(f.key("key-a").await, KeyCheck::New));
    assert_eq!(f.link.calls(), Vec::<String>::new());
}

/// The entry checks past the writer's drain cutoff, with or without the
/// read-only retrieval. The gate records that it was asked.
async fn enter_past_cutoff(
    f: &Fixture,
    receipts: bool,
    key: &str,
    body: &[u8],
    asked: &std::sync::atomic::AtomicBool,
) -> Result<Entry<()>> {
    enter(
        f.storage.as_ref(),
        receipts.then_some(f.storage.as_ref()),
        &caller(),
        &full(key),
        &crate::container::held_launch::request_hash(body),
        &orch_core::test_support::FixedClock::at(1_000),
        async {
            asked.store(true, std::sync::atomic::Ordering::Release);
            Ok(Ok(()))
        },
    )
    .await
}

fn refused_by_the_writer(entry: Result<Entry<()>>) -> bool {
    matches!(
        entry,
        Err(Error(coordinator::Error::Start(start)))
            if matches!(&*start, StartError::Store(error)
                if error.to_string().contains("SQLite writer is closed"))
    )
}

#[tokio::test]
async fn past_the_writer_cutoff_a_stored_receipt_answers_before_the_gate() {
    let f = fixture().await;
    let scope = RequestScope::of(&caller(), &full("key-a")).unwrap();
    f.storage
        .transaction(caller(), Lane::Entities, move |unit| {
            let hash = crate::container::held_launch::request_hash(b"body");
            unit.store_request_key(&scope, "run.start", &hash, "run_a", 1_000)
        })
        .await
        .unwrap();
    f.storage
        .set_write_drain_deadline(std::time::Instant::now());
    let gate = std::sync::atomic::AtomicBool::new(false);

    let same = enter_past_cutoff(&f, true, "key-a", b"body", &gate).await;
    assert!(matches!(same, Ok(Entry::Replay(Some(run))) if run == "run_a"));
    let changed = enter_past_cutoff(&f, true, "key-a", b"another", &gate).await;
    assert!(matches!(
        changed,
        Err(Error(coordinator::Error::Start(start)))
            if matches!(*start, StartError::RequestKeyConflict)
    ));
    let absent = enter_past_cutoff(&f, true, "key-b", b"body", &gate).await;
    assert!(refused_by_the_writer(absent));
    let without = enter_past_cutoff(&f, false, "key-a", b"body", &gate).await;
    assert!(refused_by_the_writer(without));
    assert!(!asked(&gate));
}

#[tokio::test]
async fn the_dispatcher_check_precedes_the_receipt_lookup_and_the_gate() {
    let f = fixture().await;
    let first = f.seed("tsk_a", |_| {}).await;
    created(&f.claim(f.input(&first, "run_a", "key-a")).await);
    let outsiders = [
        orch_core::store::Principal::Worker {
            identity: "worker-identity".into(),
        },
        orch_core::store::Principal::Task {
            identity: "task-identity".into(),
            task: "tsk_a".into(),
            run: "run_a".into(),
            lineage: "lineage".into(),
            epoch: 1,
        },
    ];
    for principal in outsiders {
        let outsider = Caller {
            principal,
            ..caller()
        };
        let gate = std::sync::atomic::AtomicBool::new(false);
        // The stored key would replay for the owner; for these it is refused
        // outright and the gate is never asked.
        let result = enter_with(&f, &outsider, "key-a", b"body", Ok(()), &gate).await;
        assert!(result.is_err());
        assert!(!asked(&gate));
    }
}

#[tokio::test]
async fn a_same_key_request_that_commits_while_this_one_waits_replays_before_any_pin() {
    let f = fixture().await;
    let first = f.seed("tsk_a", |_| {}).await;
    let input = f.input(&first, "run_a", "key-a");
    // The other request holds the gate and commits its claim; this one's
    // first lookup missed, and only the repeat under the gate sees the key.
    let entry = enter(
        f.storage.as_ref(),
        None,
        &caller(),
        &full("key-a"),
        &crate::container::held_launch::request_hash(b"body"),
        &orch_core::test_support::FixedClock::at(1_000),
        async {
            created(&f.claim(input).await);
            Ok(Ok(()))
        },
    )
    .await
    .unwrap();
    assert!(matches!(entry, Entry::Replay(Some(run)) if run == "run_a"));
    assert_eq!(f.link.count("pin"), 1);
    assert_eq!(f.link.count("submit"), 1);
}

/// The first lookup misses at virtual time 1_000. The gate then commits the
/// claim, which stores the key, and virtual time moves to `then_ms` before the
/// repeat lookup. `body` is what this request sent.
async fn enter_as_time_passes(f: &Fixture, body: &[u8], then_ms: i64) -> Result<Entry<()>> {
    let first = f.seed("tsk_a", |_| {}).await;
    let input = f.input(&first, "run_a", "key-a");
    let clock = orch_core::test_support::FixedClock::at(1_000);
    enter(
        f.storage.as_ref(),
        None,
        &caller(),
        &full("key-a"),
        &crate::container::held_launch::request_hash(body),
        &clock,
        async {
            created(&f.claim(input).await);
            clock.set_ms(then_ms);
            Ok(Ok(()))
        },
    )
    .await
}

#[tokio::test]
async fn a_receipt_still_live_after_the_gate_wait_replays_or_conflicts() {
    let last_live = 1_000 + orch_core::store::request_keys::KEY_TTL_MS - 1;
    let f = fixture().await;
    let entry = enter_as_time_passes(&f, b"body", last_live).await.unwrap();
    assert!(matches!(entry, Entry::Replay(Some(run)) if run == "run_a"));
    let f = fixture().await;
    let error = enter_as_time_passes(&f, b"another", last_live)
        .await
        .err()
        .expect("a changed body is a conflict while the key lives");
    assert!(matches!(
        error,
        Error(coordinator::Error::Start(start)) if matches!(*start, StartError::RequestKeyConflict)
    ));
}

#[tokio::test]
async fn a_retained_receipt_that_expires_during_the_gate_wait_supplies_neither_replay_nor_conflict()
{
    let expired = 1_000 + orch_core::store::request_keys::KEY_TTL_MS;
    for body in [&b"body"[..], b"another"] {
        let f = fixture().await;
        let entry = enter_as_time_passes(&f, body, expired).await.unwrap();
        assert!(matches!(entry, Entry::Admitted(())));
        // The expired row is still stored: judged at its own time it replays.
        // Only the lookup's own time made this request fresh.
        assert!(matches!(f.key("key-a").await, KeyCheck::Replay(run) if run == "run_a"));
        assert_eq!(f.link.count("pin"), 1);
        assert_eq!(f.link.count("submit"), 1);
    }
}

#[tokio::test]
async fn an_execution_key_already_admitted_is_refused_before_any_pin_or_commit() {
    let f = fixture().await;
    let first = f.seed("tsk_a", |_| {}).await;
    created(&f.claim(f.input(&first, "run_a", "key-a")).await);
    let before = f.durable().await;
    let pins = f.link.count("pin");
    // The same execution key through a second claim, and through the
    // reservation-first path, is refused outright: the body never runs.
    let refused = f.runs.claim(
        f.submit("run_a"),
        0,
        INSTANCE.into(),
        Box::new(|_, _| panic!("a re-admitted key must not reach the claims lane")),
    );
    assert!(matches!(refused, Err(runtime::Error::Association)));
    assert_eq!(f.link.count("pin"), pins);
    assert_eq!(f.link.count("submit"), 1);
    assert_eq!(f.durable().await, before);
}

const RUNTIME_MS: u64 = 4_321;

/// Every usage field set, each to a different count, so that losing one or
/// counting one twice cannot leave an assertion green.
fn usage() -> orch_core::usage::RunUsage {
    orch_core::usage::RunUsage {
        tokens_input: Some(11),
        tokens_output: Some(7),
        tokens_reasoning: Some(5),
        tokens_cache_read: Some(3),
        tokens_cache_write: Some(2),
        model: Some("model-x".into()),
        adapter_version: Some("cli-1.2.3".into()),
    }
}

/// The run's persisted usage is the finish's, and the project totals hold it
/// exactly once: one run, its runtime and every token count.
async fn assert_usage_counted_once(f: &Fixture, run: &str) {
    let view = f.storage.read(caller()).await.unwrap();
    assert_eq!(view.read_run_usage(run).await.unwrap(), Some(usage()));
    let totals = view.read_totals().await.unwrap();
    assert_eq!(
        (
            totals.runs,
            totals.runtime_ms,
            totals.tokens_input,
            totals.tokens_output,
            totals.tokens_reasoning,
            totals.tokens_cache_read,
            totals.tokens_cache_write,
        ),
        (1, RUNTIME_MS, Some(11), Some(7), Some(5), Some(3), Some(2))
    );
}

/// The finish a trusted terminal observation settles, for a claim-made row.
/// The workspace is the remote one: nothing local may be removed for it.
fn finish_record(reservation: &PeerReservation, remove_workspace: bool) -> FinishRecord {
    let lease = &reservation.lease;
    FinishRecord {
        project: caller().project,
        run: lease.run.clone(),
        task: lease.task.clone(),
        agent: lease.agent.clone(),
        lineage: lease.lineage.clone(),
        epoch: lease.epoch,
        outcome: RunOutcome {
            status: orch_domain::RunStatus::Succeeded,
            finished_at: "2026-12-09T00:00:00Z".into(),
            error: None,
            error_kind: None,
            tokens: None,
        },
        result: Some("unverified result".into()),
        usage: usage(),
        last_event_number: None,
        event_gaps: vec![],
        policy: FinishPolicy {
            decision: Some(DecisionContext::Ordinary),
            attempt: 1,
            max_attempts: 1,
            task_autonomous: false,
            remote_controlled: false,
            approval_policy: None,
            completion_override: None,
            local_accounting: false,
            runtime_ms: RUNTIME_MS,
            remove_workspace,
            now_ms: 1_796_000_000_000,
            retry: None,
        },
    }
}

fn succeeded() -> RemoteOutcome {
    RemoteOutcome::Succeeded {
        summary: "ok".into(),
        files_changed: vec![],
        branch: None,
        review_results: None,
        tokens: None,
    }
}

/// A worker's result closes only a bound row.
async fn bind(f: &Fixture, reservation: &PeerReservation) {
    let bound = f
        .runs
        .bind(reservation.clone())
        .expect("admit the bind")
        .wait()
        .await
        .expect("join the bind");
    assert!(matches!(bound.as_ref(), Ok(Phase::Bound)), "{bound:?}");
}

async fn settle(
    f: &Fixture,
    reservation: &PeerReservation,
    record: &FinishRecord,
) -> Arc<std::result::Result<Phase, runtime::Error>> {
    f.runs
        .settle(
            reservation.clone(),
            record.clone(),
            &orch_domain::OrchestratorConfig::default().scheduling,
        )
        .unwrap()
        .wait()
        .await
        .unwrap()
}

/// The worker's stream says only that it ended: a hint, with nothing trusted.
async fn hint(f: &Fixture, run: &str) {
    f.link.send(
        run,
        RemoteRunEvent::terminal_hint("2026-12-09T00:00:00Z".into()),
    );
    assert!(
        f.runs
            .next(ALIAS, run)
            .await
            .unwrap()
            .unwrap()
            .is_terminal_hint()
    );
}

async fn reservation_state(
    f: &Fixture,
    run: &str,
) -> orch_core::store::leases::restart::PeerReservationState {
    f.storage
        .read(caller())
        .await
        .unwrap()
        .read_peer_reservation(ALIAS, run)
        .await
        .unwrap()
        .unwrap()
        .state
}

async fn finished_runs(f: &Fixture) -> u64 {
    f.storage
        .read(caller())
        .await
        .unwrap()
        .read_totals()
        .await
        .unwrap()
        .runs
}

/// A settlement that must leave the fenced row exactly as the claim made it.
async fn stays_held(f: &Fixture, held: &Durable, run: &str) {
    assert_eq!(&f.durable().await, held);
    assert_ne!(
        reservation_state(f, run).await,
        orch_core::store::leases::restart::PeerReservationState::Closed
    );
    assert_eq!(f.link.count("closed-ack"), 0, "no acknowledgement");
    assert_eq!(finished_runs(f).await, 0);
}

#[tokio::test]
async fn unknown_hint_only_wrong_identity_stale_and_uncertain_close_leave_the_row_held() {
    use std::sync::atomic::Ordering::Release;
    let f = fixture().await;
    let task = f.seed("tsk_a", |_| {}).await;
    let phase = f.claim(f.input(&task, "run_a", "key-a")).await;
    let made = created(&phase);
    let reservation = made.reservation.clone();
    bind(&f, &reservation).await;
    let record = finish_record(&reservation, false);
    let held = f.durable().await;
    assert_eq!(held.leases.len(), 1);

    // Unknown is not an outcome, and a bare finish record is not authority.
    f.link.send("run_a", RemoteRunEvent::Unknown);
    f.runs.next(ALIAS, "run_a").await.unwrap();
    f.link.terminal.lock().unwrap().replace(succeeded());
    let done = settle(&f, &reservation, &record).await;
    assert!(
        matches!(done.as_ref(), Err(runtime::Error::Unknown)),
        "{done:?}"
    );
    stays_held(&f, &held, "run_a").await;

    // A terminal hint alone: the worker supplied no trusted observation.
    hint(&f, "run_a").await;
    f.link.terminal.lock().unwrap().take();
    let done = settle(&f, &reservation, &record).await;
    assert!(
        matches!(done.as_ref(), Err(runtime::Error::Transport(_))),
        "{done:?}"
    );
    stays_held(&f, &held, "run_a").await;

    // The original binding names another controller: the wrong identity.
    f.link.terminal.lock().unwrap().replace(succeeded());
    f.link.wrong_controller.store(true, Release);
    let done = settle(&f, &reservation, &record).await;
    assert!(
        matches!(done.as_ref(), Err(runtime::Error::Association)),
        "{done:?}"
    );
    stays_held(&f, &held, "run_a").await;
    f.link.wrong_controller.store(false, Release);

    // A challenge superseded before it was confirmed is stale.
    f.link.stale_terminal.store(true, Release);
    let done = settle(&f, &reservation, &record).await;
    assert!(
        matches!(done.as_ref(), Err(runtime::Error::Transport(_))),
        "{done:?}"
    );
    stays_held(&f, &held, "run_a").await;
    f.link.stale_terminal.store(false, Release);

    // A close that rolled back unknown: held, never acknowledged.
    f.faults.arm(CommitFault::RolledBackUnknown).unwrap();
    let done = settle(&f, &reservation, &record).await;
    assert!(
        matches!(done.as_ref(), Err(runtime::Error::Store(_))),
        "{done:?}"
    );
    stays_held(&f, &held, "run_a").await;
    assert_eq!(f.agents().await, 0);
}

#[tokio::test]
async fn a_known_committed_close_precedes_the_one_ack_and_retires_the_claim() {
    let f = fixture().await;
    let task = f.seed("tsk_a", |_| {}).await;
    let phase = f.claim(f.input(&task, "run_a", "key-a")).await;
    let reservation = created(&phase).reservation.clone();
    bind(&f, &reservation).await;
    let record = finish_record(&reservation, false);
    assert_eq!(
        runtime::test_support::retained(&f.runs, ALIAS, "run_a"),
        (true, true, false),
        "the claim retains its stream and its attempt"
    );
    hint(&f, "run_a").await;
    f.link.terminal.lock().unwrap().replace(succeeded());
    // The commit's outcome is unknown, but it did commit: no acknowledgement
    // may follow an unknown close.
    f.faults.arm(CommitFault::CommittedUnknown).unwrap();
    let done = settle(&f, &reservation, &record).await;
    assert!(
        matches!(done.as_ref(), Err(runtime::Error::Store(_))),
        "{done:?}"
    );
    assert_eq!(f.link.count("closed-ack"), 0);
    assert_eq!(
        runtime::test_support::retained(&f.runs, ALIAS, "run_a"),
        (true, true, false),
        "nothing is retired on an unknown close"
    );
    // Read back as closed, the retry is the known close: it acknowledges once
    // and retires the stream and the attempt, and finishes nothing twice.
    let done = settle(&f, &reservation, &record).await;
    assert!(
        matches!(done.as_ref(), Ok(Phase::AlreadyClosed)),
        "{done:?}"
    );
    assert_eq!(f.link.count("closed-ack"), 1);
    assert_eq!(
        runtime::test_support::retained(&f.runs, ALIAS, "run_a"),
        (false, false, false)
    );
    let durable = f.durable().await;
    assert!(durable.leases.is_empty());
    assert_eq!(durable.agents, 0);
    assert_eq!(
        reservation_state(&f, "run_a").await,
        orch_core::store::leases::restart::PeerReservationState::Closed
    );
    assert_eq!(finished_runs(&f).await, 1, "one finish, counted once");
    assert_usage_counted_once(&f, "run_a").await;
    let stored = f.task("tsk_a").await;
    // The worker's confirmed outcome, not the record's own, decided it.
    assert!(
        matches!(&stored.entity, Entity::Task(t) if t.status == TaskStatus::Review
            && t.proof.as_ref().is_some_and(|p| p.agent_summary.as_deref() == Some("ok"))),
        "{stored:?}"
    );
    // A duplicate finish closes nothing twice; its acknowledgement repeats.
    let again = settle(&f, &reservation, &record).await;
    assert!(
        matches!(again.as_ref(), Ok(Phase::AlreadyClosed)),
        "{again:?}"
    );
    assert_eq!(f.link.count("closed-ack"), 2);
    assert_eq!(finished_runs(&f).await, 1);
    assert_usage_counted_once(&f, "run_a").await;
}

#[tokio::test]
async fn a_first_known_close_settles_once_and_a_refused_ack_cannot_undo_it() {
    for ack_fails in [false, true] {
        let f = fixture().await;
        let task = f.seed("tsk_a", |_| {}).await;
        let phase = f.claim(f.input(&task, "run_a", "key-a")).await;
        let reservation = created(&phase).reservation.clone();
        bind(&f, &reservation).await;
        let record = finish_record(&reservation, false);
        hint(&f, "run_a").await;
        f.link.terminal.lock().unwrap().replace(succeeded());
        f.link
            .ack_fails
            .store(ack_fails, std::sync::atomic::Ordering::Release);
        let done = settle(&f, &reservation, &record).await;
        assert!(matches!(done.as_ref(), Ok(Phase::Settled)), "{done:?}");
        assert_eq!(f.link.count("closed-ack"), usize::from(!ack_fails));
        assert_eq!(f.link.count("ack-refused"), usize::from(ack_fails));
        assert!(f.durable().await.leases.is_empty(), "ack={ack_fails}");
        assert_eq!(
            reservation_state(&f, "run_a").await,
            orch_core::store::leases::restart::PeerReservationState::Closed
        );
        assert_eq!(finished_runs(&f).await, 1);
        assert_usage_counted_once(&f, "run_a").await;
        // The worker's duplicate finish after a refused or accepted ack closes
        // nothing twice and counts nothing twice.
        let again = settle(&f, &reservation, &record).await;
        assert!(
            matches!(again.as_ref(), Ok(Phase::AlreadyClosed)),
            "{again:?}"
        );
        assert_usage_counted_once(&f, "run_a").await;
        assert_eq!(
            runtime::test_support::retained(&f.runs, ALIAS, "run_a"),
            (false, false, false)
        );
        // No Agent row existed or was created, and the remote workspace
        // belongs to the worker: nothing local is asked to be removed.
        assert_eq!(f.agents().await, 0);
        let view = f.storage.read(caller()).await.unwrap();
        for id in 1..=8 {
            assert!(view.read_intent(id).await.unwrap().is_none(), "intent {id}");
        }
        let stored = view.get(EntityKind::Run, "run_a").await.unwrap().unwrap();
        assert!(matches!(&stored.entity, Entity::Run(r) if r.workspace_path == "remote:worker"));
    }
}

#[tokio::test]
async fn a_remote_finish_carrying_the_local_removal_flag_is_refused_and_leaves_the_row_held() {
    // The control for the workspace assertions above: a record that asked for
    // the local removal disagrees with the supervised remote claim, so it
    // settles nothing. A remote finish is built with the flag clear.
    let f = fixture().await;
    let task = f.seed("tsk_a", |_| {}).await;
    let phase = f.claim(f.input(&task, "run_a", "key-a")).await;
    let reservation = created(&phase).reservation.clone();
    bind(&f, &reservation).await;
    let held = f.durable().await;
    hint(&f, "run_a").await;
    f.link.terminal.lock().unwrap().replace(succeeded());
    let done = settle(&f, &reservation, &finish_record(&reservation, true)).await;
    assert!(
        matches!(
            done.as_ref(),
            Err(runtime::Error::Store(StoreError::InvalidFinish(_)))
        ),
        "{done:?}"
    );
    stays_held(&f, &held, "run_a").await;
}

#[tokio::test]
async fn a_transport_that_does_not_answer_the_native_preflight_refuses() {
    struct Silent;
    #[async_trait]
    impl RemoteExecutionAuthority for Silent {}
    let f = fixture().await;
    assert!(
        Silent.preflight_original(&f.submit("run_a")).is_err(),
        "an unimplemented preflight must not read as fits"
    );
}

#[tokio::test]
async fn a_refused_preflight_precedes_any_pin_claim_or_send_and_releases_the_key() {
    use std::sync::atomic::Ordering::{Acquire, Release};
    let f = fixture().await;
    // A due retry: a claim would consume it, so only the refusal keeps it.
    let task = f
        .seed("tsk_a", |t| {
            t.status = TaskStatus::Retrying;
            t.attempts = 1;
        })
        .await;
    f.storage
        .transaction(caller(), Lane::Entities, |u| {
            u.put_retry(&orch_core::store::retries::Retry {
                task: "tsk_a".into(),
                attempt: 1,
                due_at: 500,
                error: "seeded".into(),
            })
        })
        .await
        .unwrap();
    let before = f.durable().await;
    assert_eq!(before.retries.len(), 1);
    f.link.refuse_preflight.store(true, Release);
    let phase = f.claim(f.input(&task, "run_a", "key-a")).await;
    assert!(
        matches!(phase.as_ref(), Ok(Phase::Claimed(Claimed::Unsendable(_)))),
        "{phase:?}"
    );
    assert_eq!(f.link.preflights.load(Acquire), 1);
    assert_eq!(f.link.calls(), Vec::<String>::new(), "no pin, no Submit");
    assert!(f.link.pinned.lock().unwrap().is_empty());
    assert!(f.link.sent.lock().unwrap().is_empty());
    assert_eq!(
        f.durable().await,
        before,
        "task and revision, Run, lease, reservation, retry"
    );
    assert!(matches!(f.key("key-a").await, KeyCheck::New));
    assert_eq!(
        runtime::test_support::retained(&f.runs, ALIAS, "run_a"),
        (false, false, false)
    );
    // Nothing was recorded for the key: once the transport can carry it, the
    // same key claims once.
    f.link.refuse_preflight.store(false, Release);
    let task = f.task("tsk_a").await;
    created(&f.claim(f.input(&task, "run_a", "key-a")).await);
    assert_eq!(f.link.calls(), ["pin:run_a", "submit:run_a"]);
    assert_eq!(f.link.preflights.load(Acquire), 2);
    // The claim consumed the due retry the refusal had left in place.
    assert!(f.durable().await.retries.is_empty());
}

/// The claim admits a key only after its stop sample and preflight. While the
/// preflight is still pending nothing is admitted, so a second claim of the
/// key cannot be refused for a first that would itself have been refused.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn nothing_is_admitted_for_a_key_while_its_preflight_is_pending() {
    use std::sync::atomic::Ordering::Release;
    let f = fixture().await;
    let task = f.seed("tsk_a", |_| {}).await;
    let (entered, started) = std::sync::mpsc::channel();
    let (release, released) = std::sync::mpsc::channel();
    *f.link.preflight_gate.lock().unwrap() = Some((entered, released));
    f.link.refuse_preflight.store(true, Release);
    let input = f.input(&task, "run_a", "key-a");
    let job = f
        .runs
        .claim(
            f.submit("run_a"),
            0,
            INSTANCE.into(),
            Box::new(move |unit, session| reserve_remote_start(unit, session, input)),
        )
        .unwrap();
    tokio::task::spawn_blocking(move || started.recv_timeout(std::time::Duration::from_secs(10)))
        .await
        .unwrap()
        .expect("the preflight began");
    assert_eq!(
        runtime::test_support::retained(&f.runs, ALIAS, "run_a"),
        (false, false, false),
        "no admitted key while the preflight is pending"
    );
    release.send(()).unwrap();
    let phase = job.wait().await.unwrap();
    assert!(
        matches!(phase.as_ref(), Ok(Phase::Claimed(Claimed::Unsendable(_)))),
        "{phase:?}"
    );
    assert_eq!(
        runtime::test_support::retained(&f.runs, ALIAS, "run_a"),
        (false, false, false)
    );
}

/// A phase that cannot be admitted ran nothing, so it admitted no key: with no
/// transport installed, and once the runtime has stopped, the claim is refused
/// and the key is still free.
#[tokio::test]
async fn a_claim_whose_phase_is_not_admitted_leaves_its_key_free() {
    let f = fixture_open(None).await;
    let task = f.seed("tsk_a", |_| {}).await;
    let refused = f.runs.claim(
        f.submit("run_a"),
        0,
        INSTANCE.into(),
        Box::new(|_, _| panic!("a refused admission must not reach the claims lane")),
    );
    assert!(matches!(refused, Err(runtime::Error::Stopped)));
    assert_eq!(
        runtime::test_support::retained(&f.runs, ALIAS, "run_a"),
        (false, false, false),
        "no transport: nothing admitted"
    );
    assert_eq!(
        f.link.preflights.load(std::sync::atomic::Ordering::Acquire),
        0
    );
    // Once the transport is installed the same key claims once.
    f.install();
    created(&f.claim(f.input(&task, "run_a", "key-a")).await);
    assert_eq!(f.link.calls(), ["pin:run_a", "submit:run_a"]);
    // After the runtime stops a further claim is refused the same way and
    // admits no second key either.
    f.runs.shutdown().await;
    let again = f.runs.claim(
        f.submit("run_b"),
        0,
        INSTANCE.into(),
        Box::new(|_, _| panic!("a stopped runtime admits no phase")),
    );
    assert!(matches!(again, Err(runtime::Error::Stopped)));
    assert_eq!(
        runtime::test_support::retained(&f.runs, ALIAS, "run_b"),
        (false, false, false)
    );
}

#[tokio::test]
async fn a_stop_at_the_claim_sample_is_typed_and_precedes_preflight_pin_and_commit() {
    use std::sync::atomic::Ordering::Acquire;
    let stops = Stops::default();
    let f = fixture_with(Some(Box::new(stops.clone()))).await;
    let task = f.seed("tsk_a", |_| {}).await;
    let before = f.durable().await;
    // The claim's own sample is the next read; it is the one that loses.
    let seen = stops.reads();
    stops.allow_reads(seen);
    let phase = f.claim(f.input(&task, "run_a", "key-a")).await;
    assert!(
        matches!(phase.as_ref(), Err(runtime::Error::ElapsedStopped)),
        "typed, not StaleEpoch or a string: {phase:?}"
    );
    assert_eq!(stops.reads(), seen + 1, "exactly one sample was taken");
    assert_eq!(f.link.calls(), Vec::<String>::new(), "no pin, no Submit");
    assert_eq!(f.link.preflights.load(Acquire), 0, "nothing was asked");
    assert_eq!(f.durable().await, before);
    assert!(matches!(f.key("key-a").await, KeyCheck::New));
    assert_eq!(
        runtime::test_support::retained(&f.runs, ALIAS, "run_a"),
        (false, false, false),
        "the admitted key is released"
    );
    // The stop is permanent, and a second key meets the same typed stop.
    let again = f.seed("tsk_b", |_| {}).await;
    let phase = f.claim(f.input(&again, "run_b", "key-b")).await;
    assert!(
        matches!(phase.as_ref(), Err(runtime::Error::ElapsedStopped)),
        "{phase:?}"
    );
    assert_eq!(f.link.calls(), Vec::<String>::new());
    // The outward mapping keeps the type, and keeps a phase failure a string.
    assert!(is_elapsed_stopped(&peer(runtime::Error::ElapsedStopped)));
    assert!(!is_elapsed_stopped(&peer(runtime::Error::Unknown)));
}

#[tokio::test]
async fn a_claim_made_reservation_binds_through_the_trusted_challenge() {
    let f = fixture().await;
    let task = f.seed("tsk_a", |_| {}).await;
    let phase = f.claim(f.input(&task, "run_a", "key-a")).await;
    let made = created(&phase);
    let bound = f
        .runs
        .bind(made.reservation.clone())
        .unwrap()
        .wait()
        .await
        .unwrap();
    assert!(matches!(bound.as_ref(), Ok(Phase::Bound)), "{bound:?}");
    let discovery = f
        .storage
        .read(caller())
        .await
        .unwrap()
        .read_peer_discovery()
        .await
        .unwrap();
    assert!(matches!(discovery.as_slice(), [PeerDiscovery::Bound(b)]
        if b.evidence == f.link.original_binding(ALIAS, "run_a").unwrap()));
}

#[tokio::test]
async fn definite_non_creation_claim_outcomes_release_only_this_claims_pin() {
    use std::sync::atomic::Ordering::Release;

    let f = fixture().await;
    // Pre-existing pins that belong to another key / another worker and a
    // legacy submit must never be touched by releasing our claim's pins.
    f.link
        .pinned
        .lock()
        .expect("seed other worker pin")
        .insert("run_other_worker".into(), "worker-instance-2".into());
    f.link
        .pin_original(ALIAS, "run_legacy")
        .expect("seed legacy pin");

    // Seed one committed claim so we can trigger Replay and KeyConflict inside
    // the claims transaction.
    let seeded = f.seed("tsk_seed", |_| {}).await;
    created(&f.claim(f.input(&seeded, "run_seed", "key-seed")).await);

    let other = f.seed("tsk_other", |_| {}).await;

    // 1. Replay: pin is released, key is free, unrelated pins stay intact.
    let phase = f.claim(f.input(&other, "run_replay", "key-seed")).await;
    assert!(
        matches!(phase.as_ref(), Ok(Phase::Claimed(Claimed::Replay(Some(run)))) if run == "run_seed"),
        "expected Replay: {phase:?}"
    );
    assert!(
        !f.link
            .pinned
            .lock()
            .expect("pinned after replay")
            .contains_key("run_replay"),
        "Replay must release its selected pin"
    );
    assert_eq!(
        runtime::test_support::retained(&f.runs, ALIAS, "run_replay"),
        (false, false, false)
    );

    // 2. KeyConflict: pin is released.
    let mut conflict = f.input(&other, "run_conflict", "key-seed");
    conflict.hash = crate::container::held_launch::request_hash(b"different body");
    let phase = f.claim(conflict).await;
    assert!(
        matches!(phase.as_ref(), Ok(Phase::Claimed(Claimed::KeyConflict))),
        "expected KeyConflict: {phase:?}"
    );
    assert!(
        !f.link
            .pinned
            .lock()
            .expect("pinned after key conflict")
            .contains_key("run_conflict"),
        "KeyConflict must release its selected pin"
    );
    assert_eq!(
        runtime::test_support::retained(&f.runs, ALIAS, "run_conflict"),
        (false, false, false)
    );

    // 3. Refused: pin is released.
    let done = f.seed("tsk_done", |t| t.status = TaskStatus::Done).await;
    let phase = f.claim(f.input(&done, "run_refused", "key-refused")).await;
    assert_eq!(refused(&phase), &Refusal::TaskUnavailable);
    assert!(
        !f.link
            .pinned
            .lock()
            .expect("pinned after refusal")
            .contains_key("run_refused"),
        "Refused must release its selected pin"
    );
    assert_eq!(
        runtime::test_support::retained(&f.runs, ALIAS, "run_refused"),
        (false, false, false)
    );

    // 4. Exhausted (both ungated and gated): pin is released and the gated
    // exhaustion seat is still handed back.
    let spent = f
        .seed("tsk_spent", |t| {
            t.status = TaskStatus::Retrying;
            t.attempts = 3;
            t.max_attempts = 3;
        })
        .await;
    let (controls, _) = e709_controls();
    let launch = Arc::new(
        Launch::open(controls.clone(), Origin::Owner, joined_controls::Row::Off).expect("launch"),
    );
    let gate = Arc::new(runtime::Gate {
        launch: launch.clone(),
        acceptance: f.link.clone(),
        exhausted: Mutex::default(),
    });
    let input = f.input(&spent, "run_exhausted", "key-exhausted");
    let phase = f
        .runs
        .claim_gated(
            f.submit("run_exhausted"),
            0,
            INSTANCE.into(),
            Box::new(move |unit, session| reserve_remote_start(unit, session, input)),
            Some(gate.clone()),
        )
        .expect("exhausted phase")
        .wait()
        .await
        .expect("exhausted result");
    assert!(
        matches!(phase.as_ref(), Ok(Phase::Claimed(Claimed::Exhausted(_)))),
        "expected Exhausted: {phase:?}"
    );
    assert!(
        !f.link
            .pinned
            .lock()
            .expect("pinned after exhausted")
            .contains_key("run_exhausted"),
        "Exhausted must release its selected pin"
    );
    assert_eq!(
        runtime::test_support::retained(&f.runs, ALIAS, "run_exhausted"),
        (false, false, false)
    );
    let seat = gate
        .exhausted
        .lock()
        .expect("exhausted seat")
        .take()
        .expect("exhausted seat handed back");
    seat.end(false);
    let _ = launch.release();

    // Every one of the four released only its own (alias, key, worker).
    assert_eq!(
        *f.link.released.lock().expect("released log"),
        vec![
            (ALIAS.into(), "run_replay".into(), INSTANCE.into()),
            (ALIAS.into(), "run_conflict".into(), INSTANCE.into()),
            (ALIAS.into(), "run_refused".into(), INSTANCE.into()),
            (ALIAS.into(), "run_exhausted".into(), INSTANCE.into()),
        ]
    );
    // Protected pins (another worker's pin and the legacy pin) remain intact.
    {
        let pinned = f.link.pinned.lock().expect("protected pins");
        assert_eq!(
            pinned.get("run_other_worker").map(String::as_str),
            Some("worker-instance-2")
        );
        assert_eq!(pinned.get("run_legacy").map(String::as_str), Some(INSTANCE));
        assert_eq!(pinned.len(), 2);
    }

    // Even when a transport does not yet implement release_selected_pin (fails
    // closed with Err), all four definite non-creation outcomes still surface
    // unchanged without turning into transport errors.
    f.link.fail_release_pin.store(true, Release);
    assert!(matches!(
        f.claim(f.input(&other, "run_replay_err", "key-seed"))
            .await
            .as_ref(),
        Ok(Phase::Claimed(Claimed::Replay(Some(run)))) if run == "run_seed"
    ));
    let mut conflict_err = f.input(&other, "run_conflict_err", "key-seed");
    conflict_err.hash = crate::container::held_launch::request_hash(b"different body");
    assert!(matches!(
        f.claim(conflict_err).await.as_ref(),
        Ok(Phase::Claimed(Claimed::KeyConflict))
    ));
    assert_eq!(
        refused(
            &f.claim(f.input(&done, "run_refused_err", "key-refused-err"))
                .await
        ),
        &Refusal::TaskUnavailable
    );
    assert!(matches!(
        f.claim(f.input(&spent, "run_exhausted_err", "key-exhausted-err"))
            .await
            .as_ref(),
        Ok(Phase::Claimed(Claimed::Exhausted(_)))
    ));
    f.link.fail_release_pin.store(false, Release);
}

#[tokio::test]
async fn unknown_commit_and_successful_creation_preserve_the_pin() {
    use std::sync::atomic::Ordering::Release;

    let f = fixture().await;
    let task = f.seed("tsk_u", |_| {}).await;

    // 1. RolledBackUnknown with unreadable fence evidence: both `claiming`
    // and the pin stay preserved until absence can be established.
    f.faults
        .arm(CommitFault::RolledBackUnknown)
        .expect("arm rolled-back unknown");
    f.storage.fail_next_read();
    let phase = f.claim(f.input(&task, "run_rb_unknown", "key-rb")).await;
    assert!(
        matches!(phase.as_ref(), Err(runtime::Error::Store(_))),
        "expected store error: {phase:?}"
    );
    assert!(
        !f.storage.read_fault_pending(),
        "the fenced read was refused"
    );
    assert!(
        f.link
            .released
            .lock()
            .expect("released after rb unknown")
            .is_empty(),
        "unknown commit must never call release_selected_pin"
    );
    assert_eq!(
        f.link
            .pinned
            .lock()
            .expect("pinned after rb unknown")
            .get("run_rb_unknown")
            .map(String::as_str),
        Some(INSTANCE),
        "pin must stay preserved after unknown commit"
    );
    assert_eq!(
        runtime::test_support::retained(&f.runs, ALIAS, "run_rb_unknown"),
        (false, false, true)
    );

    // 2. CommittedUnknown: pin and claiming stay preserved; no Submit, no release.
    let task = f.task("tsk_u").await;
    f.faults
        .arm(CommitFault::CommittedUnknown)
        .expect("arm committed unknown");
    let phase = f.claim(f.input(&task, "run_cm_unknown", "key-cm")).await;
    assert!(
        matches!(phase.as_ref(), Err(runtime::Error::Store(_))),
        "expected store error: {phase:?}"
    );
    assert!(
        f.link
            .released
            .lock()
            .expect("released after cm unknown")
            .is_empty(),
        "committed unknown must never call release_selected_pin"
    );
    assert_eq!(
        f.link
            .pinned
            .lock()
            .expect("pinned after cm unknown")
            .get("run_cm_unknown")
            .map(String::as_str),
        Some(INSTANCE)
    );
    assert_eq!(
        runtime::test_support::retained(&f.runs, ALIAS, "run_cm_unknown"),
        (false, false, true)
    );
    assert_eq!(f.link.count("submit"), 0);

    // 3. Successful creation: pin is consumed by submit_original, never released.
    let f2 = fixture().await;
    let task2 = f2.seed("tsk_ok", |_| {}).await;
    created(&f2.claim(f2.input(&task2, "run_created", "key-ok")).await);
    assert!(
        f2.link
            .released
            .lock()
            .expect("released after created")
            .is_empty(),
        "successful creation must never call release_selected_pin"
    );
    assert_eq!(f2.link.count("submit"), 1);

    // 4. Successful creation whose Submit fails (Unsent): never releases pin.
    let f3 = fixture().await;
    let task3 = f3.seed("tsk_unsent", |_| {}).await;
    f3.link.fail_submit.store(true, Release);
    let phase = f3.claim(f3.input(&task3, "run_unsent", "key-unsent")).await;
    assert!(
        matches!(phase.as_ref(), Err(runtime::Error::Unsent { .. })),
        "expected Unsent: {phase:?}"
    );
    assert!(
        f3.link
            .released
            .lock()
            .expect("released after unsent")
            .is_empty(),
        "committed creation with Unsent must never call release_selected_pin"
    );
}

#[tokio::test]
async fn pin_release_leaves_retry_and_existing_dispatch_unchanged() {
    let f = fixture().await;
    // Seed a retrying task whose retry deadline is in the future (now_ms = 1_000).
    let retrying = f
        .seed("tsk_retry", |t| {
            t.status = TaskStatus::Retrying;
            t.attempts = 1;
            t.max_attempts = 3;
        })
        .await;
    f.storage
        .transaction(caller(), Lane::Entities, |u| {
            u.put_retry(&orch_core::store::retries::Retry {
                task: "tsk_retry".into(),
                attempt: 1,
                due_at: 5_000,
                error: "prior failure".into(),
            })
        })
        .await
        .expect("seed future retry");

    // Attempt 1 (too early): Refused(RetryNotDue), pin released, retry row kept.
    let phase = f.claim(f.input(&retrying, "run_retry", "key-early")).await;
    assert!(
        matches!(refused(&phase), Refusal::RetryNotDue { .. }),
        "expected RetryNotDue: {phase:?}"
    );
    assert!(
        f.link
            .pinned
            .lock()
            .expect("pinned after not due")
            .is_empty(),
        "refused retry must release its pin"
    );
    assert_eq!(f.durable().await.retries.len(), 1);
    assert_eq!(f.link.count("submit"), 0);

    // Attempt 2 (once due, reusing the same execution key): pin is free so the
    // retry claims, consumes the retry row, and dispatches once.
    let mut due_input = f.input(&retrying, "run_retry", "key-due");
    due_input.selection.now_ms = 5_000;
    let phase = f.claim(due_input).await;
    let made = created(&phase);
    assert_eq!(made.lease.task, "tsk_retry");
    assert_eq!(made.lease.run, "run_retry");
    assert!(f.durable().await.retries.is_empty());
    assert_eq!(f.link.count("submit"), 1);
    assert!(
        f.link
            .pinned
            .lock()
            .expect("pinned after submit")
            .is_empty()
    );

    // Once the lease finishes, existing dispatch of a fresh task proceeds
    // identically.
    let lease = made.lease.clone();
    f.storage
        .transaction(caller(), Lane::Entities, move |u| {
            u.release_lease(&lease.task, &lease.lineage, lease.epoch)?;
            Ok(())
        })
        .await
        .expect("release finished lease");
    let fresh = f.seed("tsk_fresh", |_| {}).await;
    let phase = f.claim(f.input(&fresh, "run_fresh", "key-fresh")).await;
    let made2 = created(&phase);
    assert_eq!(made2.lease.task, "tsk_fresh");
    assert_eq!(f.link.count("submit"), 2);
}
