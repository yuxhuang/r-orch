//! Controlled outbound cuts with real SQLite and an accepting silent link.
use super::*;
mod admission;
mod caller_drop;
mod drain;
mod first_close;
mod recovery;
use crate::container::{
    EngineSeams,
    assembly::{ElapsedSeam, Inactive, TestSeam, build_with_seam},
};
use orch_core::{
    store::leases::restart::PeerReservationState,
    test_support::{FixedClock, SeqIdGenerator},
};
use std::{
    future::{Future, poll_fn},
    os::unix::fs::PermissionsExt,
    path::Path,
    sync::atomic::{AtomicUsize, Ordering},
    task::Poll,
    time::Duration,
};
use tokio::sync::oneshot;

const NOW: i64 = 1_796_000_000_000;
const BOUND: Duration = Duration::from_secs(10);
const ORIGINAL: &str = "run_original";
const ORIGINAL_KEY: &str = "original";
const TASK: &str = "tsk_a";

async fn within<T>(future: impl Future<Output = T>) -> T {
    tokio::time::timeout(BOUND, future)
        .await
        .expect("fixture did not reach its next cut")
}

fn holder() -> Holder {
    Holder {
        kind: LockKind::Daemon,
        pid: std::process::id(),
        started_at: "synthetic".into(),
        binary_version: "test".into(),
        executable: "synthetic".into(),
    }
}

fn acquire(root: &Path) -> Arc<DataDir> {
    Arc::new(DataDir::acquire(&root.join("data"), &holder()).unwrap())
}

async fn open(root: &Path, data: Arc<DataDir>) -> (Inactive, CommitControl) {
    open_with_stops(root, data, Stops::default()).await
}

async fn open_with_stops(
    root: &Path,
    data: Arc<DataDir>,
    stops: Stops,
) -> (Inactive, CommitControl) {
    let paths = Paths::new(root);
    std::fs::create_dir_all(paths.root()).unwrap();
    let image = root.join("unused-held-image");
    std::fs::write(&image, "#!/bin/sh\nexit 127\n").unwrap();
    std::fs::set_permissions(&image, std::fs::Permissions::from_mode(0o700)).unwrap();
    let (send, receive) = std::sync::mpsc::channel();
    let owner = build_with_seam(
        root.into(),
        data,
        caller(),
        image,
        EnvSnapshot {
            base: vec![("HOME".into(), root.as_os_str().into())],
            forced: vec![],
        },
        EngineSeams {
            clock: Arc::new(FixedClock::at(NOW)),
            ids: Arc::new(SeqIdGenerator::new()),
            global_config_path: Some(root.join("global.yml")),
            claude_prompt_directory: Some(root.join("prompts")),
        },
        ElapsedSeam {
            source: Some(Box::new(stops)),
        },
        TestSeam {
            faults: Some(send),
            gate: None,
        },
    )
    .await
    .unwrap();
    (owner, receive.try_recv().unwrap())
}

#[derive(Clone)]
struct Directory {
    agents: Vec<Agent>,
    observations: Arc<AtomicUsize>,
}

impl Directory {
    fn new(agents: Vec<Agent>) -> Self {
        Self {
            agents,
            observations: Arc::default(),
        }
    }
}

#[async_trait]
impl RemoteReads for Directory {
    async fn observe(&self) -> orch_core::Result<Vec<(Agent, Option<String>)>> {
        self.observations.fetch_add(1, Ordering::SeqCst);
        Ok(self
            .agents
            .iter()
            .cloned()
            .map(|agent| (agent, Some(INSTANCE.into())))
            .collect())
    }

    async fn roster(&self, limit: usize) -> orch_core::Result<Option<Vec<Agent>>> {
        Ok((self.agents.len() <= limit).then(|| self.agents.clone()))
    }

    async fn controller_id(&self) -> orch_core::Result<String> {
        Ok(CONTROLLER.into())
    }
}

fn outbound(
    owner: &Inactive,
    storage: Arc<dyn Storage>,
    directory: impl RemoteReads + 'static,
) -> Outbound {
    Outbound::new(
        storage,
        caller(),
        owner.lifecycle.clone(),
        owner.peer.clone(),
        Arc::new(directory),
        Arc::new(LiquidTemplateEngine::new()),
        Arc::new(FileSkillLoader::new()),
        orch_domain::default_config(),
        Arc::new(FixedClock::at(NOW)),
        Arc::new(SeqIdGenerator::new()),
        Arc::new(crate::events::EventBus::new()),
    )
}

async fn install(owner: &Inactive) -> Arc<Link> {
    let recovery = owner.peer.prepare().await.unwrap();
    let link = Link::new(owner.storage.clone(), owner.peer.take_issuer().unwrap());
    let handles = recovery
        .iter()
        .map(|_| RemoteExecuteHandle {
            pid: 0,
            events: Box::pin(futures::stream::pending()),
        })
        .collect();
    owner
        .peer
        .install(link.clone(), link.clone(), handles)
        .unwrap();
    link
}

async fn seed(storage: &dyn Storage, task: &'static str) -> Record {
    storage
        .transaction(caller(), Lane::Entities, move |unit| {
            let mut row = orch_core::test_support::make_task();
            row.id = task.into();
            row.scope = Some(vec![format!("{task}/**")]);
            row.workspace_mode = Some(orch_domain::WorkspaceMode::Shared);
            unit.create(Entity::Task(Box::new(row)))
        })
        .await
        .unwrap()
}

fn claim_input(task: &Record) -> ClaimInput {
    ClaimInput {
        selection: RemoteClaimRequest {
            task_id: task.entity.id().into(),
            task_revision: task.revision,
            agent_id: REMOTE.into(),
            run_id: ORIGINAL.into(),
            now_ms: NOW,
            prompt: "original prompt".into(),
            workspace_path: format!("remote:{ALIAS}"),
        },
        projection: projection(),
        explicit: false,
        key: full(ORIGINAL_KEY),
        hash: crate::container::held_launch::request_hash(b"original"),
        controller: CONTROLLER.into(),
        alias: ALIAS.into(),
        plan: None,
    }
}

fn original_submit() -> RemoteSubmit {
    RemoteSubmit {
        alias: ALIAS.into(),
        exec_key: ORIGINAL.into(),
        agent_id: "w-agent".into(),
        from: "cli".into(),
        prompt: "original prompt".into(),
        title: "original task".into(),
        priority: 3,
        review_criteria: vec![],
        goal_id: None,
    }
}

#[derive(Debug, PartialEq)]
struct Rows {
    task: Record,
    run: Option<Record>,
    leases: Vec<orch_core::store::leases::Lease>,
    reservation: Option<orch_core::store::leases::restart::PeerReservationRecord>,
    discovery: Vec<PeerDiscovery>,
}

async fn rows(storage: &dyn Storage, task: &str, run: &str) -> Rows {
    let view = storage.read(caller()).await.unwrap();
    Rows {
        task: view.get(EntityKind::Task, task).await.unwrap().unwrap(),
        run: view.get(EntityKind::Run, run).await.unwrap(),
        leases: view.read_leases().await.unwrap(),
        reservation: view.read_peer_reservation(ALIAS, run).await.unwrap(),
        discovery: view.read_peer_discovery().await.unwrap(),
    }
}

fn assert_present(rows: &Rows, staged: &Created) {
    assert_eq!(rows.task, staged.task);
    assert_eq!(rows.run.as_ref(), Some(&staged.run));
    assert_eq!(rows.leases, std::slice::from_ref(&staged.lease));
    let original = rows.reservation.as_ref().expect("exact reservation");
    assert_eq!(original.reservation, staged.reservation);
    assert_eq!(original.state, PeerReservationState::Uncertain);
    assert_eq!(
        rows.discovery,
        [PeerDiscovery::Uncertain(staged.reservation.clone())]
    );
}

fn assert_send(link: &Link, run: &str, worker: &str) {
    assert_eq!(
        link.calls(),
        [format!("pin:{run}"), format!("submit:{run}")]
    );
    let enqueued = link.sent.lock().unwrap();
    assert!(matches!(enqueued.as_slice(), [sent]
        if sent.exec_key == run && sent.alias == ALIAS && sent.agent_id == worker));
}

fn assert_unsent(link: &Link) {
    assert_eq!(link.calls(), [format!("pin:{ORIGINAL}")]);
    assert!(link.sent.lock().unwrap().is_empty());
}

async fn head(storage: &dyn Storage) -> RestartSession {
    storage
        .transaction(caller(), Lane::Entities, |unit| unit.get_restart_session())
        .await
        .unwrap()
        .unwrap()
}

async fn close(owner: Inactive, link: Arc<Link>, data: Arc<DataDir>, root: &Path) {
    owner.peer.shutdown().await;
    owner.lifecycle.shutdown().await;
    let storage = owner.storage.clone();
    // A known serial barrier follows all drained producers and precedes first close.
    storage
        .transaction(caller(), Lane::Entities, |unit| unit.get_restart_session())
        .await
        .unwrap()
        .expect("serial owner barrier");
    storage.close().await.unwrap();
    drop((owner, link, storage));
    assert!(matches!(DataDir::acquire(&root.join("data"), &holder()),
        Err(DataDirError::Held(found)) if found.contains("synthetic")));
    drop(data);
}

type Release = std::sync::mpsc::Sender<()>;

fn stage_claim(
    owner: &Inactive,
    task: &Record,
    rollback: bool,
) -> (
    runtime::Job,
    oneshot::Receiver<(Created, RestartSession)>,
    Release,
    oneshot::Receiver<()>,
) {
    let input = claim_input(task);
    let (stage, staged) = oneshot::channel();
    let (release, released) = std::sync::mpsc::channel();
    let (exit, exited) = oneshot::channel();
    let job = owner
        .peer
        .claim(
            original_submit(),
            0,
            INSTANCE.into(),
            Box::new(move |unit, session| {
                let made = reserve_remote_start(unit, session, input)?;
                let Claimed::Created(created) = &made else {
                    panic!("original did not stage: {made:?}");
                };
                let scope = RequestScope::of(unit.caller(), &full(ORIGINAL_KEY))?;
                let hash = crate::container::held_launch::request_hash(b"original");
                assert_eq!(
                    unit.check_request_key(&scope, "run.start", &hash, NOW)?,
                    KeyCheck::Replay(ORIGINAL.into())
                );
                let witness = Created {
                    task: unit.get(EntityKind::Task, &created.lease.task)?.unwrap(),
                    run: unit.get(EntityKind::Run, &created.lease.run)?.unwrap(),
                    lease: unit.get_lease(&created.lease.task)?.unwrap(),
                    reservation: unit
                        .get_peer_reservation(ALIAS, ORIGINAL)?
                        .unwrap()
                        .reservation,
                };
                stage.send((witness, session.clone())).unwrap();
                released
                    .recv_timeout(BOUND)
                    .map_err(|_| StoreError::Unrepresentable)?;
                exit.send(()).unwrap();
                if rollback {
                    Err(StoreError::Unrepresentable)
                } else {
                    Ok(made)
                }
            }),
        )
        .unwrap();
    (job, staged, release, exited)
}

fn request(task: &str, agent: &str, key: &str, explicit: bool) -> Request {
    Request {
        task: task.into(),
        agent: agent.into(),
        key: full(key),
        explicit,
    }
}

/// This port belongs to B alone. A and the peer runtime use the original
/// storage handle. Observe actual write polls and callbacks alongside B.
struct Lookups {
    storage: Arc<SqliteStorage>,
    trace: Arc<Mutex<Vec<Lookup>>>,
    hold: Mutex<Option<(usize, oneshot::Receiver<()>)>>,
}

#[derive(Debug, PartialEq, Eq)]
enum Lookup {
    Enter(usize),
    Pending(usize),
    Body(usize),
    Return(usize),
}

#[async_trait]
impl Storage for Lookups {
    async fn read(
        &self,
        identity: Caller,
    ) -> orch_core::store::Result<Box<dyn orch_core::store::ReadSnapshot>> {
        self.storage.read(identity).await
    }

    async fn write(
        &self,
        identity: Caller,
        lane: Lane,
        work: orch_core::store::WriteWork,
    ) -> orch_core::store::Result<()> {
        assert_eq!(identity, caller());
        assert_eq!(lane, Lane::Entities);
        let ordinal = {
            let mut trace = self.trace.lock().unwrap();
            let ordinal = 1 + trace
                .iter()
                .filter(|event| matches!(event, Lookup::Enter(_)))
                .count();
            trace.push(Lookup::Enter(ordinal));
            ordinal
        };
        let hold = self.hold.lock().unwrap().take_if(|(at, _)| *at == ordinal);
        if let Some((_, release)) = hold {
            release.await.expect("release the pre-forward hold");
        }
        let trace = self.trace.clone();
        let mut write = std::pin::pin!(self.storage.write(
            identity,
            lane,
            Box::new(move |unit| {
                trace.lock().unwrap().push(Lookup::Body(ordinal));
                work(unit)
            })
        ));
        let first = poll_fn(|cx| Poll::Ready(write.as_mut().poll(cx))).await;
        let result = match first {
            Poll::Ready(result) => result,
            Poll::Pending => {
                self.trace.lock().unwrap().push(Lookup::Pending(ordinal));
                write.await
            }
        };
        result?;
        self.trace.lock().unwrap().push(Lookup::Return(ordinal));
        Ok(())
    }

    async fn write_daemon_owned(
        &self,
        identity: Caller,
        lane: Lane,
        work: orch_core::store::WriteWork,
        evidence: Arc<dyn orch_core::store::CommitEvidence>,
    ) -> orch_core::store::Result<()> {
        self.storage
            .write_daemon_owned(identity, lane, work, evidence)
            .await
    }
}

impl Lookups {
    fn saw(&self, event: Lookup) -> bool {
        self.trace.lock().unwrap().contains(&event)
    }
}

/// A directory whose last look, the second of a dispatch, is answered just
/// before the alias is removed and added again, as another thread can between
/// that look and the claim.
struct Replaced {
    directory: Directory,
    runs: Arc<PeerRuns>,
    looks: Arc<AtomicUsize>,
}

#[async_trait]
impl RemoteReads for Replaced {
    async fn observe(&self) -> orch_core::Result<Vec<(Agent, Option<String>)>> {
        self.directory.observe().await
    }
    async fn roster(&self, limit: usize) -> orch_core::Result<Option<Vec<Agent>>> {
        self.directory.roster(limit).await
    }
    async fn controller_id(&self) -> orch_core::Result<String> {
        self.directory.controller_id().await
    }
    fn numbers(&self) -> std::collections::BTreeMap<String, u64> {
        self.runs.aliases.numbers()
    }
    fn unchanged(&self, alias: &str, number: u64) -> bool {
        let unchanged = self.runs.aliases.unchanged(alias, number);
        if self.looks.fetch_add(1, Ordering::SeqCst) == 1 {
            self.runs
                .aliases
                .begin_removal(alias)
                .expect("no claim is under way yet")
                .ended();
            super::removal::online(&self.runs);
        }
        unchanged
    }
}

#[tokio::test]
async fn a_dispatch_selected_before_a_re_add_claims_nothing_on_it() {
    let root = tempfile::tempdir().expect("a new project");
    let root = root.path();
    let data = acquire(root);
    let (owner, _) = open(root, data.clone()).await;
    let link = install(&owner).await;
    let task = seed(owner.storage.as_ref(), TASK).await;
    super::removal::online(&owner.peer);
    let looks = Arc::new(AtomicUsize::new(0));
    let dispatch = outbound(
        &owner,
        owner.storage.clone(),
        Replaced {
            directory: Directory::new(vec![projection()]),
            runs: owner.peer.clone(),
            looks: looks.clone(),
        },
    );

    let refused = dispatch
        .dispatch(request(TASK, REMOTE, "selected", false))
        .await
        .expect("the stale dispatch answers");
    assert_eq!(looks.load(Ordering::SeqCst), 2, "the replacement happened");
    // The claim's refusal. Either look would have answered "unavailable".
    assert_eq!(refused, Dispatched::Blocked("remote"));
    assert!(link.calls().is_empty(), "no pin and no Submit");
    let state = rows(owner.storage.as_ref(), TASK, "run_0000001").await;
    assert_eq!(state.task, task);
    assert!(state.run.is_none() && state.leases.is_empty());
    assert!(state.reservation.is_none() && state.discovery.is_empty());
    assert!(owner.peer.aliases.online(ALIAS), "the new link stays");

    // A selection made on the new registration is served.
    let outcome = dispatch
        .dispatch(request(TASK, REMOTE, "reselected", false))
        .await
        .expect("the fresh dispatch answers");
    let Dispatched::Submitted { run, .. } = &outcome else {
        panic!("{outcome:?}");
    };
    assert_send(&link, run, "w-agent");
    drop(dispatch);
    close(owner, link, data, root).await;
}

/// Completed lookup and Pending must occur in the same dispatch poll. The
/// guard remains held across that poll, and the second lookup has not begun.
async fn pending_after_first_lookup<T>(
    mut b: std::pin::Pin<&mut impl Future<Output = T>>,
    lookups: &Lookups,
) {
    within(poll_fn(|cx| {
        assert!(
            b.as_mut().poll(cx).is_pending(),
            "B finished before registering on the gate"
        );
        if lookups.saw(Lookup::Return(1)) {
            assert!(!lookups.saw(Lookup::Enter(2)));
            Poll::Ready(())
        } else {
            Poll::Pending
        }
    }))
    .await;
}

#[derive(Clone, Copy)]
enum Passage {
    Live,
    SameTask,
    Abandon,
    PeerStopped,
    ClosedFirst,
    LateFirst { forward: bool },
}

async fn passage(case: Passage) {
    let root = tempfile::tempdir().unwrap();
    let root = root.path();
    let data = acquire(root);
    let (owner, _) = open(root, data.clone()).await;
    let link = install(&owner).await;
    let a = seed(owner.storage.as_ref(), TASK).await;
    let same_task = matches!(case, Passage::SameTask);
    let b = if same_task {
        a.clone()
    } else {
        seed(owner.storage.as_ref(), "tsk_b").await
    };
    let mut other = projection();
    other.id = "other-agent@worker".into();
    other.name = "OtherAgent@worker".into();
    let (allow, held) = oneshot::channel();
    let hold = match case {
        Passage::Abandon => Some((2, held)),
        Passage::LateFirst { forward: false } => Some((1, held)),
        _ => None,
    };
    let lookups = Arc::new(Lookups {
        storage: owner.storage.clone(),
        trace: Default::default(),
        hold: Mutex::new(hold),
    });
    let directory = Directory::new(vec![projection(), other.clone()]);
    let dispatch = outbound(&owner, lookups.clone(), directory.clone());
    let b_request = request(b.entity.id(), &other.id, "contender", false);
    let mut contender = Box::pin(dispatch.dispatch(b_request));
    // A uses the real lifecycle guard and peer Claims entry. The fixture
    // pauses A before invoking the phase so B can register while SQLite is free.
    let guard = owner.lifecycle.admit_claim().await.unwrap().unwrap();
    let late = matches!(case, Passage::LateFirst { .. });
    if !late {
        pending_after_first_lookup(contender.as_mut(), &lookups).await;
        assert!(link.calls().is_empty());
    }
    let (job, staged, release, exited) = stage_claim(&owner, &a, false);
    let (staged, _) = within(staged).await.unwrap();
    assert!(
        poll_fn(|cx| Poll::Ready(contender.as_mut().poll(cx)))
            .await
            .is_pending()
    );

    if let Passage::LateFirst { forward } = case {
        assert!(lookups.saw(Lookup::Enter(1)));
        assert_eq!(lookups.saw(Lookup::Pending(1)), forward);
        assert!(!lookups.saw(Lookup::Body(1)));
        assert!(!lookups.saw(Lookup::Enter(2)));
    } else {
        assert!(lookups.saw(Lookup::Return(1)));
        assert!(!lookups.saw(Lookup::Enter(2)));
    }
    assert_unsent(&link);
    assert_eq!(directory.observations.load(Ordering::SeqCst), 0);
    assert_eq!(link.preflights.load(std::sync::atomic::Ordering::SeqCst), 1);

    if matches!(case, Passage::Abandon) {
        let waiting = tokio::spawn(async move {
            let _guard = guard;
            job.wait().await
        });
        owner.peer.abandon();
        assert!(matches!(
            within(waiting).await.unwrap(),
            Err(runtime::Error::Stopped)
        ));
        let joined = within(owner.peer.shutdown()).await;
        assert!(matches!(joined.as_slice(), [Err(error)] if error.is_cancelled()));
        // B can already pass the checked gate while A has no writer verdict.
        // Holding before forwarding makes the second lookup a passage witness
        // independent of congestion and of the stopped peer admission.
        within(poll_fn(|cx| {
            assert!(
                contender.as_mut().poll(cx).is_pending(),
                "B completed before its held second lookup"
            );
            if lookups.saw(Lookup::Enter(2)) {
                Poll::Ready(())
            } else {
                Poll::Pending
            }
        }))
        .await;
        assert!(!lookups.saw(Lookup::Pending(2)));
        assert!(!lookups.saw(Lookup::Body(2)));
        assert_unsent(&link);
        release.send(()).unwrap();
        within(exited).await.unwrap();
        owner
            .storage
            .transaction(caller(), Lane::Entities, |_| Ok(()))
            .await
            .unwrap();
        allow.send(()).unwrap();
        let result = within(contender.as_mut()).await;
        assert_stopped_peer(result);
        assert!(lookups.saw(Lookup::Return(2)));
        assert_unsent(&link);
    } else {
        let mut stopping = Box::pin(owner.peer.shutdown());
        let stop = matches!(case, Passage::PeerStopped | Passage::ClosedFirst);
        if stop {
            assert!(
                poll_fn(|cx| Poll::Ready(stopping.as_mut().poll(cx)))
                    .await
                    .is_pending()
            );
        }
        if matches!(case, Passage::LateFirst { forward: false }) {
            drop(contender);
            release.send(()).unwrap();
            within(exited).await.unwrap();
            created(&within(job.wait()).await.unwrap());
            drop(guard);
            within(stopping).await;
            assert!(!lookups.saw(Lookup::Body(1)));
            assert_send(&link, ORIGINAL, "w-agent");
            assert_present(&rows(owner.storage.as_ref(), TASK, ORIGINAL).await, &staged);
            drop(dispatch);
            close(owner, link, data, root).await;
            return;
        }
        release.send(()).unwrap();
        within(exited).await.unwrap();
        let phase = within(job.wait()).await.unwrap();
        assert_eq!(created(&phase).reservation, staged.reservation);
        assert_send(&link, ORIGINAL, "w-agent");

        if stop {
            let joined = within(stopping.as_mut()).await;
            assert!(matches!(joined.as_slice(), [Ok(joined)] if Arc::ptr_eq(joined, &phase)));
        }
        if matches!(case, Passage::ClosedFirst) {
            owner.lifecycle.shutdown().await;
        }
        // Late B now completes its exact queued lookup but still cannot pass.
        if matches!(case, Passage::LateFirst { forward: true }) {
            pending_after_first_lookup(contender.as_mut(), &lookups).await;
        }
        drop(guard);
        let outcome = within(contender.as_mut()).await;
        match case {
            Passage::Live | Passage::LateFirst { forward: true } => {
                assert!(
                    matches!(outcome, Ok(Dispatched::Submitted { task, run, agent, alias, .. })
                    if task == b.entity.id() && run == "run_0000001" && agent == other.id && alias == ALIAS)
                );
                assert_eq!(
                    link.calls(),
                    [
                        format!("pin:{ORIGINAL}"),
                        format!("submit:{ORIGINAL}"),
                        "pin:run_0000001".into(),
                        "submit:run_0000001".into(),
                    ]
                );
                let sent = link.sent.lock().unwrap();
                assert!(
                    matches!(sent.as_slice(), [first, second] if first.exec_key == ORIGINAL
                    && second.exec_key == "run_0000001" && second.agent_id == "other-agent" && second.alias == ALIAS)
                );
            }
            Passage::SameTask => {
                assert_eq!(outcome.unwrap(), Dispatched::Blocked("unavailable"));
                assert_eq!(directory.observations.load(Ordering::SeqCst), 0);
                assert_send(&link, ORIGINAL, "w-agent");
            }
            Passage::PeerStopped => {
                assert_stopped_peer(outcome);
                assert_eq!(directory.observations.load(Ordering::SeqCst), 2);
                assert_send(&link, ORIGINAL, "w-agent");
            }
            Passage::ClosedFirst => {
                assert!(matches!(outcome, Err(Error(coordinator::Error::Stopped))));
                // SR-1: the gate looks for a receipt before it answers Stopped,
                // and a miss there is not looked up again.
                assert!(!lookups.saw(Lookup::Enter(3)));
                assert_eq!(directory.observations.load(Ordering::SeqCst), 0);
                assert_send(&link, ORIGINAL, "w-agent");
            }
            _ => unreachable!(),
        }
        assert!(lookups.saw(Lookup::Return(2)));
        drop(stopping);
    }

    drop(contender);
    let joined = owner.peer.shutdown().await;
    let state = rows(owner.storage.as_ref(), TASK, ORIGINAL).await;
    if matches!(case, Passage::Live | Passage::LateFirst { .. }) {
        assert_eq!(state.leases.len(), 2);
        assert!(matches!(joined.as_slice(), [Ok(a), Ok(b)]
            if created(a).lease.run == ORIGINAL && created(b).lease.run == "run_0000001"));
        let Ok(b_phase) = &joined[1] else {
            unreachable!()
        };
        let b_claim = created(b_phase);
        let b_rows = rows(
            owner.storage.as_ref(),
            &b_claim.lease.task,
            &b_claim.lease.run,
        )
        .await;
        assert_eq!(b_rows.task, b_claim.task);
        assert_eq!(b_rows.run.as_ref(), Some(&b_claim.run));
        assert!(b_rows.leases.contains(&b_claim.lease));
        assert!(matches!(&b_rows.reservation, Some(record)
            if record.reservation == b_claim.reservation && record.state == PeerReservationState::Uncertain));
    } else {
        assert_present(&state, &staged);
        if !same_task {
            assert_eq!(
                rows(owner.storage.as_ref(), b.entity.id(), "run_0000001")
                    .await
                    .task,
                b
            );
        }
    }
    drop(dispatch);
    close(owner, link, data, root).await;
}

fn assert_stopped_peer(result: Result<Dispatched>) {
    assert!(
        matches!(result, Err(Error(coordinator::Error::Peer(ref reason)))
        if *reason == runtime::Error::Stopped.to_string()),
        "{result:?}"
    );
}

#[tokio::test]
async fn checked_gate_excludes_a_live_contender_until_the_original_commits() {
    passage(Passage::Live).await;
}

#[tokio::test]
async fn checked_gate_passes_the_same_task_to_early_status_refusal() {
    passage(Passage::SameTask).await;
}

#[tokio::test]
async fn internal_abandonment_releases_the_guard_before_the_writer_verdict() {
    passage(Passage::Abandon).await;
}

#[tokio::test]
async fn orderly_peer_stop_joins_the_original_then_refuses_a_checked_contender() {
    passage(Passage::PeerStopped).await;
}

#[tokio::test]
async fn lifecycle_close_first_refuses_the_registered_contender_after_its_gate_lookup() {
    passage(Passage::ClosedFirst).await;
}

#[tokio::test]
async fn late_first_entities_lookup_queues_behind_the_staged_claim() {
    passage(Passage::LateFirst { forward: true }).await;
}

#[tokio::test]
async fn pre_forward_pending_is_not_an_ordinary_writer_offer() {
    passage(Passage::LateFirst { forward: false }).await;
}

/// E451 on the path that launches no child: a task with a leftover removal is
/// refused before any pin, claim or send, and an unrelated one is submitted.
#[tokio::test]
async fn a_leftover_removal_holds_only_its_own_outbound_claim() {
    let root = tempfile::tempdir().unwrap();
    let root = root.path();
    let data = acquire(root);
    let (owner, _) = open(root, data.clone()).await;
    let link = install(&owner).await;
    let held = seed(owner.storage.as_ref(), TASK).await;
    seed(owner.storage.as_ref(), "tsk_b").await;
    owner
        .storage
        .transaction(caller(), Lane::Entities, |unit| {
            unit.add_intent(
                &orch_core::store::intents::IntentPayload::WorkspaceRemove { task: TASK.into() },
                NOW,
            )?;
            Ok(())
        })
        .await
        .unwrap();
    let dispatch = outbound(
        &owner,
        owner.storage.clone(),
        Directory::new(vec![projection()]),
    );

    let refused = dispatch
        .dispatch(request(TASK, REMOTE, "leftover", false))
        .await
        .unwrap();
    assert_eq!(refused, Dispatched::Blocked("recovery"));
    assert!(link.calls().is_empty());
    let state = rows(owner.storage.as_ref(), TASK, "run_0000001").await;
    assert_eq!(state.task, held);
    assert!(state.run.is_none() && state.leases.is_empty());
    assert!(state.reservation.is_none() && state.discovery.is_empty());

    let outcome = dispatch
        .dispatch(request("tsk_b", REMOTE, "unrelated", false))
        .await
        .unwrap();
    assert!(
        matches!(&outcome, Dispatched::Submitted { task, run, .. }
            if task == "tsk_b" && run == "run_0000001"),
        "{outcome:?}"
    );
    assert_send(&link, "run_0000001", "w-agent");
    drop(dispatch);
    close(owner, link, data, root).await;
}
