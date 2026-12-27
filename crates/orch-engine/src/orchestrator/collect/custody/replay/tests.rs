//! §4 proofs against the inactive native lifecycle: the real R37 entry, real
//! SQLite and the file reference, real held children and the real R28 stop
//! replay. Only the ledger under test is disabled code.

use std::panic::AssertUnwindSafe;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;

use async_trait::async_trait;
use futures::FutureExt;
use orch_core::Result as CoreResult;
use orch_core::process::{
    EnvInheritance, HeldChild, HeldEntry, HeldProcessManager, HeldSpawn, NoopSpawnAdmission,
    SpawnAdmission, SpawnReservation, StdioMode,
};
use orch_core::store::{
    Entity, EntityKind, Lane, Principal, Storage, StorageExt,
    intents::{Intent, IntentPayload},
};
use orch_core::test_support::clock::FixedClock;
use orch_domain::{AgentStatus, RunStatus, TaskStatus, WorkspaceMode};
use orch_infra::data_dir::{DataDir, Holder, LockKind};
use orch_infra::process::held::LinuxHeldProcessManager;
use orch_infra::process::{EnvSnapshot, gate::SpawnWork};
use orch_infra::sqlite::{ConnectionRole, Synchronous, open_connection};
use tokio::sync::mpsc::UnboundedReceiver;

use super::*;
use crate::container::assembly::{
    CommitControl, CommitFault, ElapsedSeam, FileInactive, Inactive, TestSeam, build_file_native,
    build_with_seam,
};
use crate::container::held_launch::{HoldAck, HoldGate};
use crate::orchestrator::claim_v2::{self, ClaimRequest, ClaimResult};
use crate::orchestrator::lifecycle_v2::assembly::{self, Job, Lifecycle, typed::Settled};
use crate::orchestrator::lifecycle_v2::process_stop::replay_page;

const AGENT: &str = "agt_replay";
const TASK: &str = "tsk_replay";
const WAIT: Duration = Duration::from_secs(30);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Backend {
    Sqlite,
    File,
}

enum Engine {
    Sqlite(Box<Inactive>),
    File(Box<FileInactive>),
}

impl Engine {
    fn lifecycle(&self) -> &Lifecycle {
        match self {
            Self::Sqlite(engine) => &engine.lifecycle,
            Self::File(engine) => &engine.lifecycle,
        }
    }

    fn storage(&self) -> Arc<dyn Storage> {
        match self {
            Self::Sqlite(engine) => engine.storage.clone(),
            Self::File(engine) => engine.storage.clone(),
        }
    }
}

fn caller() -> Caller {
    named("owner")
}

fn named(identity: &str) -> Caller {
    Caller {
        project: "synthetic-replay".into(),
        principal: Principal::Owner {
            identity: identity.into(),
        },
    }
}

fn holder() -> Holder {
    Holder {
        kind: LockKind::Daemon,
        pid: std::process::id(),
        started_at: "synthetic".into(),
        binary_version: "test".into(),
        executable: "/synthetic".into(),
    }
}

/// `PATH` holds only the shell alias, so no installed CLI can be found.
fn environment(root: &Path) -> EnvSnapshot {
    use std::os::unix::fs::PermissionsExt;
    let alias = root.join("bash");
    std::fs::write(&alias, b"#!/bin/sh\nexec /bin/sh -c \"$2\"\n").unwrap();
    std::fs::set_permissions(alias, std::fs::Permissions::from_mode(0o700)).unwrap();
    EnvSnapshot {
        base: vec![
            ("PATH".into(), root.as_os_str().into()),
            ("HOME".into(), root.as_os_str().into()),
        ],
        forced: vec![],
    }
}

fn image(root: &Path) -> PathBuf {
    let image = root.join("held-image");
    if !image.exists() {
        crate::container::held_image::place(&image);
    }
    image
}

struct Fixture {
    root: tempfile::TempDir,
    backend: Backend,
    clock: Arc<FixedClock>,
    engine: Option<Engine>,
    faults: Option<CommitControl>,
    /// Weak, so a lifetime's end still releases the data lock.
    data: Weak<DataDir>,
    holds: Option<UnboundedReceiver<HoldAck>>,
}

impl Fixture {
    async fn new(backend: Backend) -> Self {
        Self::open_fixture(backend, false).await
    }

    async fn open_fixture(backend: Backend, held: bool) -> Self {
        let root = tempfile::tempdir().unwrap();
        std::fs::create_dir(root.path().join(".orchestry")).unwrap();
        let mut fixture = Self {
            root,
            backend,
            clock: Arc::new(FixedClock::new()),
            engine: None,
            faults: None,
            data: Weak::new(),
            holds: None,
        };
        fixture.start(held).await;
        fixture
            .storage()
            .transaction(caller(), Lane::Entities, |unit| {
                let mut agent = orch_core::test_support::make_agent();
                agent.id = AGENT.into();
                agent.adapter = "shell".into();
                agent.status = AgentStatus::Idle;
                agent.current_task = None;
                agent.config.command = Some("echo up > up; exec /bin/sleep 300".into());
                unit.create(Entity::Agent(Box::new(agent)))?;
                let mut task = orch_core::test_support::make_task();
                task.id = TASK.into();
                task.status = TaskStatus::Todo;
                task.attempts = 0;
                task.assignee = None;
                task.workspace_mode = Some(WorkspaceMode::Shared);
                unit.create(Entity::Task(Box::new(task)))?;
                Ok(())
            })
            .await
            .unwrap();
        fixture
    }

    /// One daemon lifetime over the same data directory.
    async fn start(&mut self, held: bool) {
        let root = self.root.path();
        let path = root.join("data");
        let data = tokio::time::timeout(WAIT, async {
            loop {
                if let Ok(data) = DataDir::acquire(&path, &holder()) {
                    break Arc::new(data);
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("the previous lifetime released its data lock");
        self.data = Arc::downgrade(&data);
        let seams = crate::container::EngineSeams {
            clock: self.clock.clone(),
            global_config_path: Some(root.join("global.yml")),
            claude_prompt_directory: Some(root.join("claude-prompts")),
            ..Default::default()
        };
        let (gate, holds) = match held.then(HoldGate::new) {
            Some((gate, holds)) => (Some(gate), Some(holds)),
            None => (None, None),
        };
        self.holds = holds;
        let engine = match self.backend {
            Backend::Sqlite => {
                let (sender, receiver) = std::sync::mpsc::channel();
                let engine = build_with_seam(
                    root.into(),
                    data,
                    caller(),
                    image(root),
                    environment(root),
                    seams,
                    ElapsedSeam::default(),
                    TestSeam {
                        gate,
                        faults: Some(sender),
                    },
                )
                .await
                .unwrap();
                self.faults = Some(receiver.recv().unwrap());
                Engine::Sqlite(Box::new(engine))
            }
            Backend::File => Engine::File(Box::new(
                build_file_native(
                    root.into(),
                    data,
                    caller(),
                    image(root),
                    environment(root),
                    seams,
                    ElapsedSeam::default(),
                    gate,
                )
                .await
                .unwrap(),
            )),
        };
        self.engine = Some(engine);
    }

    async fn stop(&mut self) {
        let engine = self.engine.take().expect("a live lifetime");
        tokio::time::timeout(WAIT, async {
            match engine {
                Engine::Sqlite(engine) => {
                    assert_eq!(engine.lifecycle.shutdown().await.failed(), 0);
                }
                Engine::File(engine) => engine.shutdown().await.unwrap(),
            }
        })
        .await
        .expect("the lifetime drains");
    }

    /// Runs a scenario that starts a child. If it unwinds, this stops the
    /// engine and then resumes the original panic. It does not detect an
    /// unproved reap.
    async fn reaping(&mut self, scenario: impl AsyncFnOnce(&mut Self)) {
        let Err(panic) = AssertUnwindSafe(scenario(self)).catch_unwind().await else {
            return;
        };
        // A queued hold would park its start, and the shutdown with it.
        self.holds = None;
        if self.engine.is_some() {
            // A shutdown that fails reports itself and keeps the first panic.
            let _ = AssertUnwindSafe(self.stop()).catch_unwind().await;
        }
        std::panic::resume_unwind(panic);
    }

    fn engine(&self) -> &Engine {
        self.engine.as_ref().expect("a live lifetime")
    }

    fn storage(&self) -> Arc<dyn Storage> {
        self.engine().storage()
    }

    fn now(&self) -> i64 {
        use orch_core::clock::Clock;
        self.clock.now_ms()
    }

    async fn dispatch(&self, key: &str) -> Job {
        std::fs::remove_file(self.root.path().join("up")).ok();
        let submitted = self.engine().lifecycle().dispatch(assembly::Request {
            task: TASK.into(),
            agent: AGENT.into(),
            key: format!("synthetic-start-{key}"),
            explicit: false,
        });
        tokio::time::timeout(WAIT, submitted)
            .await
            .expect("the dispatch is admitted")
            .unwrap()
    }

    async fn lease(&self) -> Option<Lease> {
        let view = self.storage().read(caller()).await.unwrap();
        view.read_lease(TASK).await.unwrap()
    }

    async fn run(&self, id: &str) -> Run {
        let view = self.storage().read(caller()).await.unwrap();
        let row = view.get(EntityKind::Run, id).await.unwrap().unwrap();
        let Entity::Run(run) = row.entity else {
            panic!("run row")
        };
        *run
    }

    async fn task(&self) -> (Revision, TaskStatus) {
        let view = self.storage().read(caller()).await.unwrap();
        let row = view.get(EntityKind::Task, TASK).await.unwrap().unwrap();
        let Entity::Task(task) = row.entity else {
            panic!("task row")
        };
        (row.revision, task.status)
    }

    async fn pending_intents(&self) -> usize {
        let view = self.storage().read(caller()).await.unwrap();
        view.read_pending_intents(0, 10).await.unwrap().len()
    }

    async fn pending_stop(&self, run: &str) -> Intent {
        let view = self.storage().read(caller()).await.unwrap();
        let mut pending = view.read_pending_intents(0, 10).await.unwrap();
        assert_eq!(pending.len(), 1);
        let stop = pending.pop().unwrap();
        assert_eq!(stop.payload, IntentPayload::ProcessStop { run: run.into() });
        stop
    }

    async fn assert_stop_finished(&self, mut pending: Intent) {
        let view = self.storage().read(caller()).await.unwrap();
        let done = view.read_intent(pending.id).await.unwrap().unwrap();
        pending.done_at = Some(self.now());
        assert_eq!(done, pending);
    }

    /// The child is up and its identity is on the run.
    async fn running(&self, key: &str) -> (Job, Lease, ProcessIdentity) {
        let job = self.dispatch(key).await;
        tokio::time::timeout(WAIT, async {
            loop {
                if self.root.path().join("up").exists()
                    && let Some(lease) = self.lease().await
                {
                    let run = self.run(&lease.run).await;
                    if run.status == RunStatus::Running
                        && let Original::Identified(identity) = Original::of(&run)
                    {
                        break (lease, identity);
                    }
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .map(|(lease, identity)| (job, lease, identity))
        .expect("the child runs and is recorded")
    }

    async fn request(&self, key: &str) -> Request {
        Request {
            task: TASK.into(),
            revision: self.task().await.0,
            key: format!("synthetic-cancel-{key}"),
        }
    }

    /// The owner's side before it submits: read the claim and pin it.
    async fn pin(&self, proofs: &mut Proofs, request: &Request) {
        let view = self.storage().read(caller()).await.unwrap();
        let row = view
            .get(EntityKind::Task, &request.task)
            .await
            .unwrap()
            .unwrap();
        let claim = match view.read_lease(&request.task).await.unwrap() {
            Some(lease) => {
                let original = Original::of(&self.run(&lease.run).await);
                Some((lease, original))
            }
            None => None,
        };
        drop(view);
        // An unusable key pins nothing; the entry refuses it too.
        let _ = proofs.pin(&caller(), request, row.revision, claim, self.now());
    }

    /// Pin, submit the real R37 entry and answer from its result.
    async fn cancel(&self, proofs: &mut Proofs, request: &Request) -> (Option<Outcome>, Reply) {
        self.pin(proofs, request).await;
        let attempt = tokio::time::timeout(
            WAIT,
            self.engine().lifecycle().cancel_unleased(request.clone()),
        )
        .await
        .expect("the cancel returns");
        let reply = proofs.answer(&caller(), request, Some(&attempt), self.now());
        (attempt.ok(), reply)
    }

    /// The process as the kernel sees it now.
    fn alive(&self, identity: &ProcessIdentity) -> bool {
        self.processes()
            .inner
            .observe(identity.pid)
            .unwrap()
            .as_ref()
            == Some(&identity.start)
    }

    /// A supervisor that owns no child, as a later daemon's does.
    fn processes(&self) -> Recording {
        Recording {
            inner: LinuxHeldProcessManager::new(
                &image(self.root.path()),
                Some(environment(self.root.path())),
                Arc::new(SpawnWork::default()),
                1,
            )
            .unwrap(),
            answers: Mutex::default(),
        }
    }

    /// The real R28 replay, keeping every identified stop it was answered.
    async fn replay_stops(&self) -> (usize, usize, Vec<(ProcessIdentity, IdentifiedStop)>) {
        let processes = self.processes();
        let page = replay_page(
            self.storage().as_ref(),
            &caller(),
            &processes,
            self.clock.as_ref(),
            0,
            10,
        )
        .await
        .unwrap();
        let answers = processes.answers.into_inner().unwrap();
        (page.finished, page.retained, answers)
    }
}

struct Recording {
    inner: LinuxHeldProcessManager,
    answers: Mutex<Vec<(ProcessIdentity, IdentifiedStop)>>,
}

#[async_trait]
impl HeldProcessManager for Recording {
    async fn spawn_held(
        &self,
        admission: Box<dyn SpawnReservation>,
        request: HeldSpawn<'_>,
    ) -> CoreResult<HeldChild> {
        self.inner.spawn_held(admission, request).await
    }

    fn observe(&self, pid: u32) -> CoreResult<Option<ProcessStart>> {
        self.inner.observe(pid)
    }

    async fn stop_identified(
        &self,
        identity: &ProcessIdentity,
        grace: Duration,
    ) -> CoreResult<IdentifiedStop> {
        let answer = self.inner.stop_identified(identity, grace).await?;
        self.answers
            .lock()
            .unwrap()
            .push((identity.clone(), answer));
        Ok(answer)
    }
}

/// The coordinator finds its lease gone, then aborts or stops and reaps its own
/// child. Only its `Cancelled` settlement is taken as that proof.
async fn reaped(job: Job) {
    let done = tokio::time::timeout(WAIT, job.wait())
        .await
        .expect("the worker withdraws")
        .unwrap();
    assert_eq!(done.typed(), Settled::Cancelled);
}

fn successor(lease: &Lease) -> Lease {
    Lease {
        run: format!("{}-next", lease.run),
        epoch: lease.epoch + 1,
        ..lease.clone()
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn replay_without_proof_is_unconfirmed() {
    for backend in [Backend::Sqlite, Backend::File] {
        let mut fx = Fixture::new(backend).await;
        fx.reaping(async |fx| {
            let mut proofs = Proofs::default();
            let (job, lease, identity) = fx.running("first").await;
            let request = fx.request("first").await;
            let project = caller().project;

            // The row is cancelled and the intent is pending: neither is proof.
            let (outcome, reply) = fx.cancel(&mut proofs, &request).await;
            assert_eq!(outcome, Some(Outcome::Cancelled), "{backend:?}");
            assert_eq!(reply, Reply::StopUnconfirmed, "{backend:?}");
            assert_eq!(fx.task().await.1, TaskStatus::Cancelled);
            assert_eq!(fx.pending_intents().await, 1);
            let (outcome, reply) = fx.cancel(&mut proofs, &request).await;
            assert_eq!(outcome, Some(Outcome::Replay), "{backend:?}");
            assert_eq!(reply, Reply::StopUnconfirmed, "{backend:?}");

            // Evidence about anything but the original claim changes nothing.
            let next = successor(&lease);
            proofs.stopped(&Stop::Reaped(&project, &next));
            proofs.stopped(&Stop::Reaped("another-project", &lease));
            proofs.stopped(&Stop::NeverMade(&project, &lease));
            let other_start = ProcessIdentity {
                pid: identity.pid,
                start: ProcessStart::from_recorded("another-start").unwrap(),
            };
            proofs.stopped(&Stop::Identified(&other_start, IdentifiedStop::Stopped));
            assert_eq!(
                fx.cancel(&mut proofs, &request).await.1,
                Reply::StopUnconfirmed
            );

            // The coordinator's reap is proof, for this scope, body and claim only.
            reaped(job).await;
            assert!(!fx.alive(&identity));
            assert_eq!(
                fx.cancel(&mut proofs, &request).await.1,
                Reply::StopUnconfirmed
            );
            proofs.stopped(&Stop::Reaped(&project, &lease));
            let (outcome, reply) = fx.cancel(&mut proofs, &request).await;
            assert_eq!(outcome, Some(Outcome::Replay), "{backend:?}");
            assert_eq!(reply, Reply::Stopped, "{backend:?}");

            let replay: Result<Outcome, Error> = Ok(Outcome::Replay);
            let other_key = Request {
                key: "synthetic-cancel-other".into(),
                ..request.clone()
            };
            let other_body = fx.request("first").await;
            assert_ne!(other_body.revision, request.revision);
            let other_task = Request {
                task: "tsk_another".into(),
                ..request.clone()
            };
            for (who, asked) in [
                (named("another"), &request),
                (caller(), &other_key),
                (caller(), &other_body),
                (caller(), &other_task),
            ] {
                let reply = proofs.answer(&who, asked, Some(&replay), fx.now());
                assert_eq!(reply, Reply::StopUnconfirmed, "{backend:?} {asked:?}");
            }
            // The same key over another body is refused by the real key row.
            let (outcome, reply) = fx.cancel(&mut proofs, &other_body).await;
            assert_eq!(outcome, Some(Outcome::KeyConflict), "{backend:?}");
            assert_eq!(reply, Reply::NotExecuted);

            // Restart: the stored key replays, the new generation holds nothing.
            let pending = fx.pending_stop(&lease.run).await;
            fx.stop().await;
            fx.start(false).await;
            fx.assert_stop_finished(pending).await;
            let mut restarted = Proofs::default();
            let (outcome, reply) = fx.cancel(&mut restarted, &request).await;
            assert_eq!(outcome, Some(Outcome::Replay), "{backend:?}");
            assert_eq!(reply, Reply::StopUnconfirmed, "{backend:?}");
            // Startup already consumed the stop. A read after the change pins
            // nothing, so even later evidence for the original cannot attach.
            assert_eq!(fx.replay_stops().await, (0, 0, vec![]), "{backend:?}");
            assert!(!fx.alive(&identity));
            restarted.stopped(&Stop::Identified(&identity, IdentifiedStop::NotRunning));
            restarted.stopped(&Stop::Reaped(&project, &lease));
            assert_eq!(
                fx.cancel(&mut restarted, &request).await.1,
                Reply::StopUnconfirmed,
                "{backend:?}"
            );
            assert_eq!(
                fx.cancel(&mut restarted, &other_body).await,
                (Some(Outcome::KeyConflict), Reply::NotExecuted),
                "{backend:?}"
            );
            fx.stop().await;
        })
        .await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn startup_finishes_a_legacy_stop_without_signalling_its_pid() {
    for backend in [Backend::Sqlite, Backend::File] {
        let mut fx = Fixture::new(backend).await;
        fx.reaping(async |fx| {
            let mut proofs = Proofs::default();
            let (job, lease, _) = fx.running("legacy").await;
            // An unrelated owned helper stays held across the restart. Its
            // live PID makes signalling the legacy row observable.
            let processes = fx.processes();
            let helper = processes
                .spawn_held(
                    NoopSpawnAdmission.reserve().await,
                    HeldSpawn {
                        command: "/bin/false",
                        args: &[],
                        entry: HeldEntry::SharedRoot(fx.root.path()),
                        env: Default::default(),
                        stdin: StdioMode::Ignore,
                        inherit_env: EnvInheritance::WithoutSecrets,
                    },
                )
                .await
                .unwrap();
            let identity = helper.identity().clone();
            let pid = identity.pid;
            let id = lease.run.clone();
            fx.storage()
                .transaction(caller(), Lane::Entities, move |unit| {
                    let row = unit.get(EntityKind::Run, &id)?.unwrap();
                    let Entity::Run(mut run) = row.entity else {
                        panic!("run row")
                    };
                    run.pid = Some(pid);
                    run.process_start = None;
                    unit.update(Entity::Run(run), row.revision)?;
                    Ok(())
                })
                .await
                .unwrap();
            assert_eq!(
                Original::of(&fx.run(&lease.run).await),
                Original::Unidentified
            );
            let request = fx.request("legacy").await;
            let (outcome, reply) = fx.cancel(&mut proofs, &request).await;
            assert_eq!(outcome, Some(Outcome::Cancelled), "{backend:?}");
            assert_eq!(reply, Reply::StopUnconfirmed);

            reaped(job).await;
            let pending = fx.pending_stop(&lease.run).await;
            fx.stop().await;
            assert!(
                fx.alive(&identity),
                "{backend:?}: helper alive before restart"
            );
            fx.start(false).await;

            assert!(
                fx.alive(&identity),
                "{backend:?}: startup signalled the helper"
            );
            fx.assert_stop_finished(pending).await;
            let run = fx.run(&lease.run).await;
            assert_eq!(
                (run.pid, run.process_start),
                (Some(pid), None),
                "{backend:?}"
            );
            assert_eq!(fx.replay_stops().await, (0, 0, vec![]), "{backend:?}");

            let mut restarted = Proofs::default();
            let (outcome, reply) = fx.cancel(&mut restarted, &request).await;
            assert_eq!(outcome, Some(Outcome::Replay));
            assert_eq!(reply, Reply::StopUnconfirmed, "{backend:?}");
            helper.abort().await.unwrap();
            // Even a confirmed exit for that PID cannot supply a previously
            // unknown start identity or reconstruct the caller's proof.
            restarted.stopped(&Stop::Identified(&identity, IdentifiedStop::NotRunning));
            restarted.stopped(&Stop::NeverMade(&caller().project, &lease));
            assert_eq!(
                fx.cancel(&mut restarted, &request).await,
                (Some(Outcome::Replay), Reply::StopUnconfirmed),
                "{backend:?}"
            );
            fx.stop().await;
        })
        .await;
    }
}

/// A reservation with no child at all: withdrawal before a PID.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_claim_that_made_no_child_needs_the_owners_word() {
    for backend in [Backend::Sqlite, Backend::File] {
        let mut fx = Fixture::new(backend).await;
        let mut proofs = Proofs::default();
        let claimed = claim_v2::claim(
            fx.storage().as_ref(),
            caller(),
            ClaimRequest {
                task_id: TASK.into(),
                task_revision: fx.task().await.0,
                agent_id: AGENT.into(),
                agent_revision: Revision::ONE,
                run_id: "run_replay_reserved".into(),
                now_ms: fx.now(),
            },
        )
        .await
        .unwrap();
        assert!(
            matches!(claimed, ClaimResult::Reserved { .. }),
            "{claimed:?}"
        );
        let lease = fx.lease().await.expect("claimed");

        // A reservation alone leaves the agent unbound, which R37 refuses.
        let early = fx.request("unbound").await;
        let (outcome, reply) = fx.cancel(&mut proofs, &early).await;
        assert_eq!(outcome, Some(Outcome::ActiveExecution), "{backend:?}");
        assert_eq!(reply, Reply::NotExecuted);
        // Bind it as a start's reservation does, and still make no child.
        fx.storage()
            .transaction(caller(), Lane::Entities, |unit| {
                let row = unit.get(EntityKind::Agent, AGENT)?.unwrap();
                let Entity::Agent(mut agent) = row.entity else {
                    panic!("agent row")
                };
                agent.status = AgentStatus::Running;
                agent.current_task = Some(TASK.into());
                unit.update(Entity::Agent(agent), row.revision)?;
                Ok(())
            })
            .await
            .unwrap();

        let request = fx.request("reserved").await;
        let (outcome, reply) = fx.cancel(&mut proofs, &request).await;
        assert_eq!(outcome, Some(Outcome::Cancelled), "{backend:?}");
        assert_eq!(reply, Reply::StopUnconfirmed, "{backend:?}");
        assert!(fx.lease().await.is_none());
        assert_eq!(
            fx.pending_intents().await,
            0,
            "a missing intent is no proof"
        );

        proofs.stopped(&Stop::NeverMade(&caller().project, &lease));
        let (outcome, reply) = fx.cancel(&mut proofs, &request).await;
        assert_eq!(outcome, Some(Outcome::Replay), "{backend:?}");
        assert_eq!(reply, Reply::Stopped, "{backend:?}");
        fx.stop().await;
    }
}

/// The claim is read while a real held helper has no PID on its run. The start
/// keeps the serial gate until it releases the child, so R37 cannot commit
/// before then; the pin stays PID-less and only the reap confirms it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_pid_less_pin_is_confirmed_only_by_the_reap() {
    for backend in [Backend::Sqlite, Backend::File] {
        let mut fx = Fixture::open_fixture(backend, true).await;
        fx.reaping(async |fx| {
            let mut proofs = Proofs::default();
            let job = fx.dispatch("held").await;
            let hold = tokio::time::timeout(WAIT, fx.holds.as_mut().unwrap().recv())
                .await
                .expect("a held helper")
                .unwrap();
            let identity = hold.identity.clone();
            let lease = fx.lease().await.expect("claimed");
            assert_eq!(
                Original::of(&fx.run(&lease.run).await),
                Original::Unrecorded
            );
            assert!(fx.alive(&identity));

            let request = fx.request("held").await;
            fx.pin(&mut proofs, &request).await;
            let mut cancel = Box::pin(fx.engine().lifecycle().cancel_unleased(request.clone()));
            assert!(
                tokio::time::timeout(Duration::from_millis(500), &mut cancel)
                    .await
                    .is_err(),
                "{backend:?}: R37 waits for the start to release its gate"
            );
            hold.proceed();
            let attempt = tokio::time::timeout(WAIT, cancel)
                .await
                .expect("the cancel is admitted");
            assert!(matches!(attempt, Ok(Outcome::Cancelled)), "{attempt:?}");
            let reply = proofs.answer(&caller(), &request, Some(&attempt), fx.now());
            assert_eq!(reply, Reply::StopUnconfirmed, "{backend:?}");

            reaped(job).await;
            assert!(!fx.alive(&identity));
            // The pin saw no PID, so no identified answer can be matched to it.
            proofs.stopped(&Stop::Identified(&identity, IdentifiedStop::NotRunning));
            assert_eq!(
                fx.cancel(&mut proofs, &request).await.1,
                Reply::StopUnconfirmed,
                "{backend:?}"
            );
            proofs.stopped(&Stop::Reaped(&caller().project, &lease));
            assert_eq!(
                fx.cancel(&mut proofs, &request).await.1,
                Reply::Stopped,
                "{backend:?}"
            );
            fx.stop().await;
        })
        .await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_successor_is_untouched_and_proves_nothing() {
    for backend in [Backend::Sqlite, Backend::File] {
        let mut fx = Fixture::new(backend).await;
        fx.reaping(async |fx| {
            let mut proofs = Proofs::default();
            let (job, original, stopped) = fx.running("original").await;
            let request = fx.request("original").await;
            assert_eq!(
                fx.cancel(&mut proofs, &request).await.1,
                Reply::StopUnconfirmed
            );
            reaped(job).await;

            fx.storage()
                .transaction(caller(), Lane::Entities, |unit| {
                    let row = unit.get(EntityKind::Task, TASK)?.unwrap();
                    let Entity::Task(mut task) = row.entity else {
                        panic!("task row")
                    };
                    task.status = TaskStatus::Todo;
                    unit.update(Entity::Task(task), row.revision)?;
                    Ok(())
                })
                .await
                .unwrap();
            let (next_job, next, running) = fx.running("successor").await;
            assert_ne!(next.run, original.run);
            assert!(next.epoch > original.epoch);

            // The original's stop intent signals only the original identity.
            let (finished, retained, answers) = fx.replay_stops().await;
            assert_eq!((finished, retained), (1, 0), "{backend:?}");
            assert_eq!(answers, [(stopped.clone(), IdentifiedStop::NotRunning)]);
            assert!(fx.alive(&running));
            assert_eq!(fx.lease().await.as_ref().map(|l| &l.run), Some(&next.run));
            assert_eq!(fx.run(&next.run).await.status, RunStatus::Running);

            proofs.stopped(&Stop::Reaped(&caller().project, &next));
            proofs.stopped(&Stop::Identified(&running, IdentifiedStop::Stopped));
            let (outcome, reply) = fx.cancel(&mut proofs, &request).await;
            assert_eq!(outcome, Some(Outcome::Replay), "{backend:?}");
            assert_eq!(reply, Reply::StopUnconfirmed, "{backend:?}");
            assert!(fx.alive(&running), "a replay signals nothing");
            for (seen, answer) in &answers {
                proofs.stopped(&Stop::Identified(seen, *answer));
            }
            assert_eq!(fx.cancel(&mut proofs, &request).await.1, Reply::Stopped);

            // The original's proof does not confirm the successor's cancel.
            let second = fx.request("successor").await;
            let (outcome, reply) = fx.cancel(&mut proofs, &second).await;
            assert_eq!(outcome, Some(Outcome::Cancelled), "{backend:?}");
            assert_eq!(reply, Reply::StopUnconfirmed, "{backend:?}");
            reaped(next_job).await;
            fx.stop().await;
        })
        .await;
    }
}

/// Cancels of a task that no lease holds, so no process is involved.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn absence_never_means_not_executed() {
    for backend in [Backend::Sqlite, Backend::File] {
        let mut fx = Fixture::new(backend).await;
        let mut proofs = Proofs::default();
        let request = fx.request("absent").await;

        // A lost reply, keyed or not, before and after the change.
        let lost = proofs.answer(&caller(), &request, None, fx.now());
        assert_eq!(lost, Reply::Unknown);
        let unkeyed = Request {
            key: String::new(),
            ..request.clone()
        };
        let (outcome, reply) = fx.cancel(&mut proofs, &unkeyed).await;
        assert_eq!((outcome, reply), (None, Reply::Unknown), "{backend:?}");

        let (outcome, reply) = fx.cancel(&mut proofs, &request).await;
        assert_eq!(outcome, Some(Outcome::Cancelled), "{backend:?}");
        assert_eq!(reply, Reply::Stopped, "nothing held the task");
        assert_eq!(
            proofs.answer(&caller(), &request, None, fx.now()),
            Reply::Unknown
        );

        // Affirmative refusals of one attempt are the only `NotExecuted`.
        let conflicting = fx.request("absent").await;
        let (outcome, reply) = fx.cancel(&mut proofs, &conflicting).await;
        assert_eq!(outcome, Some(Outcome::KeyConflict), "{backend:?}");
        assert_eq!(reply, Reply::NotExecuted);
        let again = fx.request("fresh").await;
        let (outcome, reply) = fx.cancel(&mut proofs, &again).await;
        assert_eq!(outcome, Some(Outcome::NotCancellable), "{backend:?}");
        assert_eq!(reply, Reply::NotExecuted);

        // The key lives one hour. After it the change is still made, and the
        // retry's error says nothing about the first attempt.
        fx.clock.advance_ms(KEY_TTL_MS - 1);
        let (outcome, reply) = fx.cancel(&mut proofs, &request).await;
        assert_eq!(outcome, Some(Outcome::Replay), "{backend:?}");
        assert_eq!(reply, Reply::Stopped);
        fx.clock.advance_ms(1);
        let (outcome, reply) = fx.cancel(&mut proofs, &request).await;
        assert_eq!(outcome, None, "{backend:?}");
        assert_eq!(reply, Reply::Unknown, "{backend:?}");
        assert_eq!(fx.task().await.1, TaskStatus::Cancelled);
        let replay: Result<Outcome, Error> = Ok(Outcome::Replay);
        assert_eq!(
            proofs.answer(&caller(), &request, Some(&replay), fx.now()),
            Reply::StopUnconfirmed,
            "the proof expired with the key"
        );
        fx.stop().await;
    }
}

/// Real COMMIT and ROLLBACK reported as unknown, and a key table that cannot be
/// read. Only SQLite can report either.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_unknown_or_unreadable_attempt_stays_unknown() {
    for (fault, committed) in [
        (CommitFault::CommittedUnknown, true),
        (CommitFault::RolledBackUnknown, false),
    ] {
        let mut fx = Fixture::new(Backend::Sqlite).await;
        let mut proofs = Proofs::default();
        let request = fx.request("unknown").await;
        fx.faults.as_ref().unwrap().arm(fault).unwrap();
        let (outcome, reply) = fx.cancel(&mut proofs, &request).await;
        assert_eq!(outcome, None, "{fault:?}");
        assert_eq!(reply, Reply::Unknown, "{fault:?}");
        assert_eq!(fx.task().await.1 == TaskStatus::Cancelled, committed);
        let (outcome, reply) = fx.cancel(&mut proofs, &request).await;
        let expected = if committed {
            Outcome::Replay
        } else {
            Outcome::Cancelled
        };
        assert_eq!(outcome, Some(expected), "{fault:?}");
        assert_eq!(reply, Reply::Stopped, "{fault:?}: nothing held the task");
        fx.stop().await;
    }

    let mut fx = Fixture::new(Backend::Sqlite).await;
    let mut proofs = Proofs::default();
    let request = fx.request("unreadable").await;
    assert_eq!(
        fx.cancel(&mut proofs, &request).await.0,
        Some(Outcome::Cancelled)
    );
    let rename = |sql: &'static str| {
        let data = fx.data.upgrade().expect("the live lifetime holds it");
        open_connection(&data, ConnectionRole::Writer, Synchronous::Full)
            .unwrap()
            .execute_batch(sql)
            .unwrap();
    };
    rename("ALTER TABLE request_keys RENAME TO request_keys_away");
    let (outcome, reply) = fx.cancel(&mut proofs, &request).await;
    assert_eq!(outcome, None);
    assert_eq!(reply, Reply::Unknown);
    rename("ALTER TABLE request_keys_away RENAME TO request_keys");
    let (outcome, reply) = fx.cancel(&mut proofs, &request).await;
    assert_eq!(outcome, Some(Outcome::Replay));
    assert_eq!(reply, Reply::Stopped);
    fx.stop().await;
}

fn lease() -> Lease {
    Lease {
        task: "task".into(),
        agent: "agent".into(),
        run: "run".into(),
        lineage: "lineage".into(),
        epoch: 7,
        expires_at: 100,
    }
}

fn pinned(number: usize) -> Request {
    Request {
        task: "task".into(),
        revision: Revision::ONE,
        key: format!("synthetic-cap-{number:05}"),
    }
}

#[test]
fn a_proof_expires_with_its_key_and_the_oldest_is_evicted() {
    let replay: Result<Outcome, Error> = Ok(Outcome::Replay);
    let mut proofs = Proofs::default();
    for number in 0..=PROOFS {
        proofs
            .pin(&caller(), &pinned(number), Revision::ONE, None, 1_000)
            .unwrap();
    }
    let mut answer = |number, now| proofs.answer(&caller(), &pinned(number), Some(&replay), now);
    assert_eq!(PROOFS, 4_096);
    assert_eq!(answer(0, 1_000), Reply::StopUnconfirmed, "evicted");
    assert_eq!(answer(1, 1_000), Reply::Stopped);
    assert_eq!(answer(PROOFS, 1_000 + KEY_TTL_MS - 1), Reply::Stopped);
    assert_eq!(answer(PROOFS, 1_000 + KEY_TTL_MS), Reply::StopUnconfirmed);
    assert!(proofs.0.is_empty());
}

#[test]
fn every_claim_field_and_the_first_pin_bind_the_proof() {
    let request = pinned(0);
    let replay: Result<Outcome, Error> = Ok(Outcome::Replay);
    let held = lease();
    let project = caller().project;
    let reply = |proofs: &mut Proofs| proofs.answer(&caller(), &request, Some(&replay), 1_000);
    let pin = |original: Original| {
        let mut proofs = Proofs::default();
        let claim = Some((lease(), original));
        proofs
            .pin(&caller(), &request, Revision::ONE, claim, 1_000)
            .unwrap();
        proofs
    };

    let changed: [fn(&mut Lease); 5] = [
        |l| l.task = "other".into(),
        |l| l.agent = "other".into(),
        |l| l.run = "other".into(),
        |l| l.lineage = "other".into(),
        |l| l.epoch += 1,
    ];
    for change in changed {
        let mut other = lease();
        change(&mut other);
        let mut proofs = pin(Original::Unrecorded);
        proofs.stopped(&Stop::Reaped(&project, &other));
        proofs.stopped(&Stop::NeverMade(&project, &other));
        assert_eq!(reply(&mut proofs), Reply::StopUnconfirmed, "{other:?}");
    }
    let renewed = Lease {
        expires_at: held.expires_at + 1,
        ..lease()
    };
    let mut proofs = pin(Original::Unrecorded);
    proofs.stopped(&Stop::Reaped(&project, &renewed));
    assert_eq!(reply(&mut proofs), Reply::Stopped);

    let mut proofs = pin(Original::Unrecorded);
    proofs.stopped(&Stop::NeverMade(&project, &held));
    assert_eq!(reply(&mut proofs), Reply::Stopped);

    // A recorded process was made, so "never made" cannot be true of it.
    let identity = ProcessIdentity {
        pid: 7,
        start: ProcessStart::from_recorded("synthetic-start").unwrap(),
    };
    for original in [
        Original::Identified(identity.clone()),
        Original::Unidentified,
    ] {
        let mut proofs = pin(original);
        proofs.stopped(&Stop::NeverMade(&project, &held));
        assert_eq!(reply(&mut proofs), Reply::StopUnconfirmed);
    }
    for answer in [
        IdentifiedStop::Stopped,
        IdentifiedStop::NotRunning,
        IdentifiedStop::Replaced,
    ] {
        let mut proofs = pin(Original::Identified(identity.clone()));
        proofs.stopped(&Stop::Identified(&identity, answer));
        assert_eq!(reply(&mut proofs), Reply::Stopped, "{answer:?}");
    }

    // A later pin of the same request cannot replace the original claim.
    let mut proofs = pin(Original::Unrecorded);
    proofs
        .pin(&caller(), &request, Revision::ONE, None, 1_000)
        .unwrap();
    assert_eq!(reply(&mut proofs), Reply::StopUnconfirmed);

    // A read at another revision is not a read of the request's claim.
    let mut proofs = Proofs::default();
    let later = Revision::ONE.next().unwrap();
    proofs.pin(&caller(), &request, later, None, 1_000).unwrap();
    assert_eq!(reply(&mut proofs), Reply::StopUnconfirmed);
}

/// The collector over the storage's own custody owner and real SQLite: the
/// cross-crate join of T16. Only a test names the storage type.
mod owner_handoff {
    use std::sync::{Arc, mpsc};
    use std::time::{Duration, Instant};

    use async_trait::async_trait;
    use orch_core::adapter::{AgentEvent, AgentEventKind};
    use orch_core::store::events::{EventGap, SequencedEvent};
    use orch_core::store::leases::Lease;
    use orch_core::store::{Entity, Lane, ReadSnapshot, Result, Revision, Storage, StorageExt};
    use orch_core::usage::UsageFeed;
    use orch_domain::{AgentStatus, RunEvent, RunEventType, TaskStatus, WorkspaceMode};
    use orch_infra::data_dir::DataDir;
    use orch_infra::sqlite::test_support::{self, CommitControl, CommitFault};
    use orch_infra::sqlite::{CustodyClaim, RefusedRows, SqliteStorage, StorageOptions};
    use serde_json::{Value, json};
    use tokio::task::JoinHandle;

    use super::{AGENT, TASK, WAIT, caller, holder};
    use crate::orchestrator::claim_v2::{self, ClaimRequest, ClaimResult};
    use crate::orchestrator::collect::UsageSeed;
    use crate::orchestrator::collect::custody::CustodyCollector;
    use crate::orchestrator::collect::custody::buffer::{
        AGGREGATE_BYTES, BATCH_BYTES, Budget, Claim, ClaimBuffer, Offered,
    };
    use crate::orchestrator::collect::custody::handle::{ClaimCustody, Handover, Refused};

    const RUN: &str = "run_replay_owner";
    const AT: &str = "2026-01-01T00:00:00.000Z";
    /// Above what a row holds inline, so the payload is a file of its own.
    const LARGE: usize = 100_000;
    const PAUSE: Duration = Duration::from_millis(100);

    /// What assembly would give the collector: one claim in the owner.
    struct Handle {
        claim: CustodyClaim,
        project: String,
        lease: Lease,
    }

    #[async_trait]
    impl ClaimCustody for Handle {
        fn number(&mut self) -> Option<u64> {
            self.claim.number()
        }

        fn submit(&mut self, fragment: Handover) -> std::result::Result<(), Box<Refused>> {
            match fragment {
                Handover::Rows(rows) => self.claim.rows(rows).map_err(|refused| {
                    let RefusedRows { error, rows } = *refused;
                    let fragment = Handover::Rows(rows);
                    Box::new(Refused { error, fragment })
                }),
                Handover::Lost(gap) => self.claim.lost(gap).map_err(|error| {
                    let fragment = Handover::Lost(gap);
                    Box::new(Refused { error, fragment })
                }),
            }
        }

        fn seal(&mut self) -> Result<()> {
            self.claim.seal(&self.project, &self.lease)
        }

        async fn settled(&mut self) -> Result<()> {
            self.claim.settled().await
        }
    }

    struct Running {
        collector: CustodyCollector,
        custody: Handle,
        budget: Arc<Budget>,
    }

    impl Running {
        fn say(&mut self, text: &str) -> Offered {
            let event = AgentEvent::new(AgentEventKind::Output, AT, json!(text));
            let run_event = RunEvent {
                timestamp: AT.into(),
                event_type: RunEventType::AgentOutput,
                data: Value::String(text.into()),
            };
            self.collector
                .receive(&mut self.custody, &event, run_event)
                .unwrap()
        }

        async fn drain(&mut self) -> Result<()> {
            self.collector.drain(&mut self.custody).await
        }
    }

    /// Wait, with the outer bound, for what another task or thread will do.
    async fn until(done: impl Fn() -> bool) {
        tokio::time::timeout(WAIT, async {
            while !done() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("the other side gets there");
    }

    /// One physical reader, so that a test decides who has it.
    fn one_reader() -> StorageOptions {
        StorageOptions {
            read_connections: 1,
            snapshot_idle: Duration::from_secs(60),
            ..StorageOptions::default()
        }
    }

    /// One claimed run in a storage of its own.
    struct Claimed {
        _root: tempfile::TempDir,
        storage: SqliteStorage,
        faults: CommitControl,
        lease: Lease,
    }

    impl Claimed {
        async fn new() -> Self {
            Self::with(StorageOptions::default()).await
        }

        async fn with(options: StorageOptions) -> Self {
            let root = tempfile::tempdir().unwrap();
            let data = DataDir::acquire(&root.path().join("data"), &holder()).unwrap();
            let (storage, faults) = test_support::open(Arc::new(data), options).unwrap();
            storage
                .transaction(caller(), Lane::Entities, |unit| {
                    let mut agent = orch_core::test_support::make_agent();
                    agent.id = AGENT.into();
                    agent.status = AgentStatus::Idle;
                    agent.current_task = None;
                    unit.create(Entity::Agent(Box::new(agent)))?;
                    let mut task = orch_core::test_support::make_task();
                    task.id = TASK.into();
                    task.status = TaskStatus::Todo;
                    task.attempts = 0;
                    task.assignee = None;
                    task.workspace_mode = Some(WorkspaceMode::Shared);
                    unit.create(Entity::Task(Box::new(task)))?;
                    Ok(())
                })
                .await
                .unwrap();
            let request = ClaimRequest {
                task_id: TASK.into(),
                task_revision: Revision::ONE,
                agent_id: AGENT.into(),
                agent_revision: Revision::ONE,
                run_id: RUN.into(),
                now_ms: 1_000,
            };
            let claimed = claim_v2::claim(&storage, caller(), request).await.unwrap();
            let ClaimResult::Reserved { lease, .. } = claimed else {
                panic!("{claimed:?}");
            };
            Self {
                _root: root,
                storage,
                faults,
                lease,
            }
        }

        /// The run's collector, resumed at `high`, over the storage's owner.
        fn run(&self, high: u64) -> Running {
            self.resumed(high, high)
        }

        /// The owner's counter resumed at `stored`, the collector at `after`.
        fn resumed(&self, stored: u64, after: u64) -> Running {
            let claim = self
                .storage
                .custody_owner()
                .unwrap()
                .claim(&caller(), &self.lease, stored)
                .unwrap();
            let budget = Budget::new(AGGREGATE_BYTES);
            let claimed = Claim::new(&caller(), &self.lease);
            let buffer = ClaimBuffer::new(claimed, budget.clone(), after);
            let seed = UsageSeed {
                adapter: "claude",
                requested_model: None,
                feed: UsageFeed::new("claude"),
            };
            Running {
                collector: CustodyCollector::new(buffer, seed),
                custody: Handle {
                    claim,
                    project: caller().project,
                    lease: self.lease.clone(),
                },
                budget,
            }
        }

        /// A pinned view, asked for until a reader takes it.
        async fn view(&self) -> Box<dyn ReadSnapshot> {
            tokio::time::timeout(WAIT, async {
                loop {
                    match self.storage.read(caller()).await {
                        Ok(view) => return view,
                        Err(_) => tokio::task::yield_now().await,
                    }
                }
            })
            .await
            .expect("a reader comes free")
        }

        /// The run's stored numbers, each with the data of its row.
        async fn stored(&self) -> Vec<(u64, Value)> {
            let view = self.view().await;
            let rows = view.read_events(RUN, 0, 1_000).await.unwrap();
            rows.into_iter()
                .map(|row| (row.seq, row.event.data))
                .collect()
        }

        /// The run's stored numbers and gaps.
        async fn coverage(&self) -> (Vec<u64>, Vec<(u64, u64)>) {
            let view = self.view().await;
            let rows = view.read_events(RUN, 0, 1_000).await.unwrap();
            let gaps = view.read_event_gaps(RUN).await.unwrap();
            let gaps = gaps.iter().map(|gap| (gap.after_seq, gap.dropped));
            (rows.iter().map(|row| row.seq).collect(), gaps.collect())
        }

        /// Keep the writer in one transaction until the sender speaks.
        async fn hold_writer(&self) -> (mpsc::Sender<()>, JoinHandle<Result<()>>) {
            let storage = self.storage.clone();
            let (entered, running) = tokio::sync::oneshot::channel();
            let (release, released) = mpsc::channel::<()>();
            let held = tokio::spawn(async move {
                storage
                    .transaction(caller(), Lane::Entities, move |_| {
                        let _ = entered.send(());
                        let _ = released.recv_timeout(WAIT);
                        Ok(())
                    })
                    .await
            });
            running.await.unwrap();
            (release, held)
        }
    }

    /// Numbers continue from the stored high, a line that cannot be kept
    /// becomes a gap under its own number, and the cut ends intake.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_collector_hands_its_numbers_to_the_one_owner() {
        let fx = Claimed::new().await;
        // A row an earlier writer stored. The high is still the caller's to
        // supply: the owner reads none.
        let lease = fx.lease.clone();
        fx.storage
            .transaction(caller(), Lane::Events, move |unit| {
                let prior = SequencedEvent {
                    seq: 40,
                    event: RunEvent {
                        timestamp: AT.into(),
                        event_type: RunEventType::AgentOutput,
                        data: json!("prior"),
                    },
                };
                unit.append_events(RUN, &lease.lineage, lease.epoch, &[prior])?;
                Ok(())
            })
            .await
            .unwrap();
        let mut run = fx.run(40);
        // No second counter for the run, through any handle of the storage.
        let handle = fx.storage.clone();
        let owner = handle.custody_owner().unwrap();
        assert!(std::ptr::eq(owner, fx.storage.custody_owner().unwrap()));
        assert!(owner.claim(&caller(), &fx.lease, 40).is_err());

        assert_eq!(run.say("first"), Offered::Retained);
        assert_eq!(run.say(&"x".repeat(BATCH_BYTES)), Offered::Lost);
        assert_eq!(run.say("third"), Offered::Retained);
        run.drain().await.unwrap();
        assert_eq!(fx.coverage().await, (vec![40, 41, 43], vec![(41, 1)]));
        assert_eq!(run.collector.buffer_mut().pending_losses(), 0);

        run.collector.cut(&mut run.custody).unwrap();
        assert_eq!(run.say("late"), Offered::AfterCut);
        run.drain().await.unwrap();
        assert_eq!(fx.coverage().await, (vec![40, 41, 43], vec![(41, 1)]));
        assert!(owner.close(Instant::now() + WAIT).await);
    }

    /// A wait dropped after admission withdraws nothing: the owner stores the
    /// rows with nobody waiting, and the next drain hands over only the rest.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_cancelled_drain_loses_and_repeats_nothing() {
        let fx = Claimed::new().await;
        let mut run = fx.run(0);
        let (release, held) = fx.hold_writer().await;
        for text in ["one", "two", "three"] {
            assert_eq!(run.say(text), Offered::Retained);
        }
        let admitted = run.custody.claim.admission_witness();
        assert!(!admitted());
        {
            let mut drain = Box::pin(run.drain());
            assert!(tokio::time::timeout(PAUSE, &mut drain).await.is_err());
            // The producer holds the fragment; only then is the wait dropped.
            until(admitted).await;
        }
        assert_eq!(run.say("four"), Offered::Retained);
        assert!(tokio::time::timeout(PAUSE, run.drain()).await.is_err());
        assert_eq!(fx.coverage().await, (vec![], vec![]));

        release.send(()).unwrap();
        // Only the writer's release matters, not the holding call's answer.
        let _ = held.await.unwrap();
        tokio::time::timeout(WAIT, async {
            while fx.coverage().await.0 != [1, 2, 3] {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("the owner carries the fragment with nobody waiting");
        run.drain().await.unwrap();
        assert_eq!(fx.coverage().await, (vec![1, 2, 3, 4], vec![]));
    }

    /// The owner refuses a fragment while it still holds another. The collector
    /// keeps the rows, their numbers and their charge, and delivers them once.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn rows_the_owner_refused_are_kept_and_stored_once() {
        let fx = Claimed::new().await;
        // Number 1 goes to the owner beside the collector, so that the owner is
        // busy when the collector's rows reach it.
        let mut run = fx.resumed(0, 1);
        let (release, held) = fx.hold_writer().await;
        assert_eq!(run.custody.claim.number(), Some(1));
        let first = EventGap {
            after_seq: 0,
            dropped: 1,
        };
        run.custody.claim.lost(first).unwrap();
        for text in ["two", "three"] {
            assert_eq!(run.say(text), Offered::Retained);
        }
        let charged = run.budget.used();
        assert!(charged > 0);
        for _ in 0..2 {
            assert!(run.drain().await.is_err());
            assert_eq!(run.budget.used(), charged);
        }
        assert_eq!(fx.coverage().await, (vec![], vec![]));

        release.send(()).unwrap();
        let _ = held.await.unwrap();
        run.custody.claim.settled().await.unwrap();
        assert_eq!(fx.coverage().await, (vec![], vec![(0, 1)]));

        run.drain().await.unwrap();
        run.drain().await.unwrap();
        let expected = vec![(2, json!("two")), (3, json!("three"))];
        assert_eq!(fx.stored().await, expected);
        assert_eq!(fx.coverage().await, (vec![2, 3], vec![(0, 1)]));
        assert_eq!(run.budget.used(), 0);
    }

    /// The commit's reply is lost and the first reread fails. The same plan is
    /// read again and finds the row or its absence: the row once or one gap,
    /// and the charge held until then.
    async fn a_failed_first_reread(fault: CommitFault, rows: &[u64], gaps: &[(u64, u64)]) {
        let fx = Claimed::new().await;
        let mut run = fx.run(0);
        // One row is one statement, which the producer's 20 ms cut cannot
        // divide: the commit that meets the fault holds the complete unit.
        let large = "x".repeat(LARGE);
        assert_eq!(run.say(&large), Offered::Retained);
        let budget = run.budget.clone();
        fx.faults.arm(fault).unwrap();
        fx.storage.fail_next_read();
        let mut drain = Box::pin(run.drain());
        // The failed read is looked for first each time, so the drain is not
        // polled again once it is seen.
        tokio::select! {
            biased;
            () = until(|| !fx.storage.read_fault_pending()) => {}
            answer = &mut drain => panic!("no reread failed: {answer:?}"),
        }
        assert!(budget.used() > 0);
        // A second fault meets the next COMMIT. A row that is there needs none
        // before the follow-up; a missing one needs one for its gap, so there
        // the fault is armed only after it.
        let committed = matches!(fault, CommitFault::CommittedUnknown);
        if committed {
            fx.faults.arm(CommitFault::CommittedUnknown).unwrap();
        }
        drain.await.unwrap();
        if committed {
            // No second COMMIT was attempted: the second fault still waits.
            assert!(fx.faults.arm(CommitFault::CommittedUnknown).is_err());
        } else {
            fx.faults.arm(CommitFault::CommittedUnknown).unwrap();
        }

        // An append made again would show here as a stored row and no gap.
        let stored: Vec<_> = rows.iter().map(|&seq| (seq, json!(large))).collect();
        assert_eq!(fx.stored().await, stored);
        assert_eq!(fx.coverage().await, (rows.to_vec(), gaps.to_vec()));
        assert_eq!(budget.used(), 0);
        // The second reread answered: the producer lives on and the claim is
        // not degraded. The next row meets the second fault and is stored.
        assert_eq!(run.say("two"), Offered::Retained);
        run.drain().await.unwrap();
        fx.faults.arm(CommitFault::CommittedUnknown).unwrap();
        let mut rows = rows.to_vec();
        rows.push(2);
        assert_eq!(fx.coverage().await, (rows, gaps.to_vec()));
    }

    #[tokio::test]
    async fn a_failed_first_reread_is_read_again_and_stores_nothing_twice() {
        a_failed_first_reread(CommitFault::CommittedUnknown, &[1], &[]).await;
    }

    #[tokio::test]
    async fn a_failed_first_reread_of_a_missing_row_ends_in_one_gap() {
        a_failed_first_reread(CommitFault::RolledBackUnknown, &[], &[(0, 1)]).await;
    }

    /// No reread succeeds. The claim is then settled from what is stored:
    /// committed rows stay, missing ones are one gap, and the charge is held
    /// until one of the two is known.
    async fn no_reread_succeeds(fault: CommitFault, rows: &[u64], gaps: &[(u64, u64)]) {
        let fx = Claimed::with(one_reader()).await;
        let mut run = fx.run(0);
        for text in ["one", "two", "three"] {
            assert_eq!(run.say(text), Offered::Retained);
        }
        let budget = run.budget.clone();
        let held = fx.view().await;
        fx.faults.arm(fault).unwrap();
        // The first reread is refused by this fault, which shows that it was
        // reached; the others get no reader.
        fx.storage.fail_next_read();
        let mut drain = Box::pin(run.drain());
        // Submit once on the current-thread runtime, then leave the drain
        // unpolled while the spawned task carries the fragment.
        std::future::poll_fn(|cx| {
            assert!(drain.as_mut().poll(cx).is_pending());
            std::task::Poll::Ready(())
        })
        .await;
        until(|| !fx.storage.read_fault_pending()).await;
        assert!(budget.used() > 0);
        tokio::time::timeout(WAIT, drain).await.unwrap().unwrap();
        drop(held);

        assert_eq!(budget.used(), 0);
        assert_eq!(fx.coverage().await, (rows.to_vec(), gaps.to_vec()));
        // The producer ended with the last reread: what follows is a gap.
        assert_eq!(run.say("four"), Offered::Retained);
        run.drain().await.unwrap();
        let mut gaps = gaps.to_vec();
        gaps.push((3, 1));
        assert_eq!(fx.coverage().await, (rows.to_vec(), gaps));
    }

    #[tokio::test]
    async fn committed_rows_that_cannot_be_reread_are_not_covered() {
        no_reread_succeeds(CommitFault::CommittedUnknown, &[1, 2, 3], &[]).await;
    }

    #[tokio::test]
    async fn missing_rows_that_cannot_be_reread_become_one_gap() {
        no_reread_succeeds(CommitFault::RolledBackUnknown, &[], &[(0, 3)]).await;
    }

    /// The commit's reply is lost. The owner rereads: rows that are there stay
    /// as they are, and rows that are not become one gap.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_lost_commit_reply_ends_in_rows_or_one_gap() {
        for (fault, expected) in [
            (CommitFault::CommittedUnknown, (vec![1, 2, 3], vec![])),
            (CommitFault::RolledBackUnknown, (vec![], vec![(0, 3)])),
        ] {
            let fx = Claimed::new().await;
            let mut run = fx.run(0);
            for text in ["one", "two", "three"] {
                assert_eq!(run.say(text), Offered::Retained);
            }
            fx.faults.arm(fault).unwrap();
            run.drain().await.unwrap();
            assert_eq!(fx.coverage().await, expected, "{fault:?}");
            // A commit met the fault: a second arm is accepted.
            fx.faults.arm(fault).unwrap();
        }
    }
}
