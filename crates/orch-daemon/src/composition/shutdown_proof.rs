//! E137 proofs on the composer itself: the order of the two drops, a transport
//! that outlives the owner, a transport join held while its observer goes, and
//! a directory owner that outlives the stop. No case puts the two halves in
//! order on the composer's behalf. Each makes its own invented project and
//! hands out no work.

use super::*;
use crate::start_locks::tests::lifetime::{contend, witness};
use crate::start_locks::tests::{Entry, tree};
use orch_core::process::{
    ExitOutcome, ExitSignal, ProcessIdentity, ProcessManager, ProcessStart, Signal, SpawnOptions,
};
use orch_core::store::{
    Caller, Entity, EntityKind, Lane, Principal, Storage, StorageExt,
    intents::IntentPayload,
    leases::{ClaimOutcome, NewLease, restart::ExecutionIdentity},
};
use orch_domain::{AgentStatus, RunStatus, TaskStatus};
use orch_engine::container::{EngineSeams, NativeEvents};
use orch_infra::{
    data_dir::{DataDirError, Holder, LockKind},
    process::{EnvSnapshot, SystemProcessManager},
    sqlite::{SqliteStorage, StorageOptions},
    storage::paths::Paths,
};
use orch_proto::handshake::ProjectId;
use std::cell::RefCell;
use std::fs::{File, OpenOptions};
use std::future::poll_fn;
use std::io::Write as _;
use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
use std::path::Path;
use std::pin::pin;
use std::sync::Weak;
use std::task::Poll;
use tokio::task::coop::unconstrained;
use tokio::time::{sleep, timeout};

const PROOF_BOUND: Duration = Duration::from_secs(10);
/// How long a retained holder is watched keeping what it holds.
const HELD_WINDOW: Duration = Duration::from_secs(1);
const POLL: Duration = Duration::from_millis(5);

type Probe = Box<dyn FnOnce(&Composition)>;

thread_local! {
    static BETWEEN_DROPS: RefCell<Option<Probe>> = const { RefCell::new(None) };
}

/// The one call the composer makes for these proofs: in `Composition::drop`,
/// after the transport is dropped and before the owner is. It only observes,
/// and it may run during an unwind, so a probe must not panic.
pub(super) fn between_drops(composition: &Composition) {
    if let Some(probe) = BETWEEN_DROPS.take() {
        probe(composition);
    }
}

/// Installs the probe for the next drop on this thread.
fn on_between_drops(probe: impl FnOnce(&Composition) + 'static) {
    BETWEEN_DROPS.set(Some(Box::new(probe)));
}

/// An invented project with a 1.0 lock file, so that both locks can be probed.
struct Invented {
    temp: tempfile::TempDir,
    project: PathBuf,
    holder: Holder,
}

impl Invented {
    fn new() -> Self {
        let temp = tempfile::tempdir().expect("invented project");
        let project = temp.path().join("project");
        std::fs::create_dir_all(Paths::new(&project).root()).expect("invented project marker");
        let image = project.join("inert-image");
        std::fs::write(&image, b"#!/bin/sh\nexit 97\n").expect("write inert image");
        std::fs::set_permissions(image, std::fs::Permissions::from_mode(0o700))
            .expect("make inert image executable");
        let holder = Holder {
            kind: LockKind::Daemon,
            pid: std::process::id(),
            started_at: "synthetic-shutdown-holder".into(),
            binary_version: "test".into(),
            executable: "/synthetic/orch".into(),
        };
        let invented = Self {
            temp,
            project,
            holder,
        };
        drop(
            DataDir::acquire(&invented.data(), &invented.holder)
                .expect("initialize invented data lock"),
        );
        std::fs::write(invented.lock_file(), b"4242\n").expect("invented legacy lock");
        std::fs::set_permissions(invented.lock_file(), std::fs::Permissions::from_mode(0o600))
            .expect("make the legacy lock private");
        invented
    }

    fn root(&self) -> &Path {
        self.temp.path()
    }

    fn data(&self) -> PathBuf {
        self.temp.path().join("data")
    }

    fn lock_file(&self) -> PathBuf {
        Paths::new(&self.project).root().join(".daemon-owner.lock")
    }

    fn legacy_lock(&self) -> Vec<Entry> {
        tree(&self.lock_file())
    }

    fn status(&self) -> PathBuf {
        Paths::new(&self.project)
            .remotes_dir()
            .join("_listener.json")
    }

    fn listener(&self) -> Listener {
        Listener {
            metadata: FileRemoteStore::new(Paths::new(&self.project)),
            status: self.status(),
            address: "127.0.0.1:0".to_owned(),
        }
    }

    fn socket(&self) -> PathBuf {
        self.temp.path().join("run").join("orch.sock")
    }

    fn socket_present(&self) -> bool {
        self.socket().try_exists().expect("read the startup socket")
    }

    /// The daemon socket of this project alone, and no session layer: a native
    /// runtime has none yet.
    fn front(&self) -> Front {
        Front {
            socket: self.socket(),
            config: ServerConfig {
                project_root: self.project.clone(),
                project_id: ProjectId { dev: 7, ino: 11 },
                instance: "shutdown-proof".into(),
                pid: std::process::id(),
                protocol: orch_proto::LOCAL_PROTOCOL,
                binary: orch_proto::BINARY_VERSION.into(),
                euid: nix::unistd::geteuid().as_raw(),
            },
            serve: Box::new(|_: &NativeRuntime, _| None),
            dispatch: None,
        }
    }

    fn locks(&self) -> StartLocks {
        crate::start_locks::take(
            &Paths::new(&self.project).root(),
            &self.data(),
            &self.holder,
            || {
                // There are no legacy endpoints in this invented project.
                Ok(false)
            },
        )
        .expect("acquire fixture start locks")
    }

    fn status_published(&self) -> bool {
        self.status()
            .try_exists()
            .expect("read fixture listener status")
    }

    /// The native lock, tried once. A free lock is taken and given back.
    fn directory_held(&self) -> bool {
        match DataDir::acquire(&self.data(), &self.holder) {
            Ok(_) => false,
            Err(DataDirError::Held(_)) => true,
            Err(error) => panic!("fixture directory probe: {error}"),
        }
    }

    async fn directory_released(&self) {
        within(async {
            while self.directory_held() {
                sleep(POLL).await;
            }
        })
        .await;
    }

    async fn listener_published(&self) {
        within(async {
            while !self.status_published() {
                sleep(POLL).await;
            }
        })
        .await;
    }

    /// Both locks refuse a fresh process, each on its own.
    async fn assert_both_locks_held(&self, legacy_before: &[Entry]) {
        contend(&self.project, "legacy-held").await;
        contend(self.root(), "native-held").await;
        assert_eq!(self.legacy_lock(), legacy_before);
    }

    /// Both locks admit a fresh process. The 1.0 file is compared first,
    /// because a successful contender writes its holder into it.
    async fn assert_both_locks_free(&self, legacy_before: &[Entry]) {
        assert_eq!(self.legacy_lock(), legacy_before);
        contend(&self.project, "legacy-free").await;
        contend(self.root(), "native-free").await;
    }
}

fn caller() -> Caller {
    Caller {
        project: "synthetic-shutdown".into(),
        principal: Principal::Owner {
            identity: "fixture-owner".into(),
        },
    }
}

async fn build(project: PathBuf, data: Arc<DataDir>) -> Result<NativeRuntime> {
    NativeRuntime::build_checked(
        project.clone(),
        data,
        caller(),
        project.join("inert-image"),
        EnvSnapshot {
            base: vec![("HOME".into(), project.as_os_str().into())],
            forced: vec![],
        },
        EngineSeams {
            global_config_path: Some(project.join("global.yml")),
            claude_prompt_directory: Some(project.join("claude-prompts")),
            ..Default::default()
        },
        |_| async { Ok::<(), Error>(()) },
    )
    .await
}

/// The real composition over a real owner and a started transport, for the
/// cases that drop it. One of the two places that name the composer's steps.
async fn started(project: PathBuf, data: Arc<DataDir>, listener: Listener) -> Composition {
    let mut composition = Composition::new(
        build(project, data)
            .await
            .expect("build the invented owner"),
    );
    composition
        .prepare(listener)
        .await
        .expect("prepare the real transport");
    composition.install().expect("install the real transport");
    composition.start();
    composition
}

/// No signal reaches these cases: a real one would reach every test in this
/// process.
struct NoSignals;

impl StopSignals for NoSignals {
    async fn recv(&mut self) {
        std::future::pending::<()>().await;
    }

    fn try_recv(&mut self) -> bool {
        false
    }
}

/// The composer's own supervisor, over its own latch and intake, with a
/// publication of READY that succeeds at once. The other place that names its
/// steps.
fn begin<B, F>(locks: StartLocks, listener: Listener, front: Front, build: B) -> Startup
where
    B: FnOnce(Arc<DataDir>) -> F + Send + 'static,
    F: Future<Output = Result<NativeRuntime>> + Send + 'static,
{
    Startup::begin(
        Arc::new(StopControl::new()),
        locks,
        listener,
        front,
        NoSignals,
        |_| Ok(()),
        build,
    )
}

async fn within<T>(future: impl Future<Output = T>) -> T {
    timeout(PROOF_BOUND, future)
        .await
        .expect("fixture proof timed out")
}

/// One look at a future. Outside the cooperative budget: a spent budget would
/// answer Pending for a future that is ready, and pass a case that must fail.
async fn pending<T>(future: impl Future<Output = T>) {
    let mut future = pin!(unconstrained(future));
    assert!(
        poll_fn(|cx| Poll::Ready(future.as_mut().poll(cx)))
            .await
            .is_pending()
    );
}

/// What a composition that was dropped may still hold.
#[derive(Debug, PartialEq, Eq)]
struct Kept {
    facade: bool,
    listener_status: bool,
    directory: bool,
}

const NOTHING: Kept = Kept {
    facade: false,
    listener_status: false,
    directory: false,
};

const EVERYTHING: Kept = Kept {
    facade: true,
    listener_status: true,
    directory: true,
};

fn kept<T: ?Sized>(fixture: &Invented, facade: &Weak<T>) -> Kept {
    Kept {
        facade: facade.upgrade().is_some(),
        listener_status: fixture.status_published(),
        directory: fixture.directory_held(),
    }
}

/// The one oracle of a finished drop, for the forward cases and, after the
/// retained holder goes, for the negative one.
async fn assert_unwound<T: ?Sized>(fixture: &Invented, facade: &Weak<T>, legacy_before: &[Entry]) {
    fixture.directory_released().await;
    assert_eq!(kept(fixture, facade), NOTHING);
    fixture.assert_both_locks_free(legacy_before).await;
}

/// The two ways a composition is dropped with no stop.
#[derive(Debug, Clone, Copy)]
enum Exit {
    Unwind,
    Cancel,
}

const EXITS: [Exit; 2] = [Exit::Unwind, Exit::Cancel];

/// Starts a composition in its own task, lends it to `lend` there, and then
/// drops it by `exit`. Answers what `lend` took, once the task has ended.
async fn start_and_drop<T: Send + 'static>(
    fixture: &Invented,
    exit: Exit,
    lend: impl FnOnce(&mut Composition) -> T + Send + 'static,
) -> T {
    let data = Arc::new(fixture.locks().data);
    let project = fixture.project.clone();
    let listener = fixture.listener();
    let (hand_over, handed) = oneshot::channel();
    let (end, ended) = oneshot::channel::<()>();
    let task = tokio::spawn(async move {
        let mut composition = started(project, data, listener).await;
        let taken = lend(&mut composition);
        assert!(hand_over.send(taken).is_ok(), "the test takes the handover");
        ended.await.expect("the test ends the composition");
        panic!("invented composer panic");
    });
    let taken = within(handed).await.expect("started composition");
    fixture.listener_published().await;
    match exit {
        Exit::Unwind => end.send(()).expect("unwind the composition"),
        Exit::Cancel => task.abort(),
    }
    let error = within(task)
        .await
        .expect_err("the composition ended with no stop");
    assert_eq!(error.is_panic(), matches!(exit, Exit::Unwind), "{error}");
    taken
}

/// What the composition held between its two drops.
#[derive(Debug)]
struct Between {
    transport_held: bool,
    owner_held: bool,
    hub_holders: usize,
}

// On a current-thread runtime the task is dropped on the test's own thread,
// which is where the probe is installed.
#[tokio::test]
async fn a_dropped_composition_releases_its_transport_while_it_still_holds_the_owner() {
    for exit in EXITS {
        let fixture = Invented::new();
        let legacy_before = fixture.legacy_lock();
        let (record, observed) = std::sync::mpsc::channel();

        let (facade, holders) = start_and_drop(&fixture, exit, move |composition| {
            let transport = composition.transport.as_ref().expect("started transport");
            // The transport's own hub, watched without holding it.
            let hub = Arc::downgrade(&transport.bridge());
            let holders = hub.strong_count();
            on_between_drops(move |composition| {
                let _ = record.send(Between {
                    transport_held: composition.transport.is_some(),
                    owner_held: composition.owner.is_some(),
                    hub_holders: hub.strong_count(),
                });
            });
            (Arc::downgrade(&composition.owner().owner()), holders)
        })
        .await;

        let between = observed
            .try_recv()
            .expect("Composition::drop calls between_drops");
        assert!(
            !between.transport_held && between.owner_held,
            "{exit:?}: {between:?}"
        );
        assert!(
            between.hub_holders < holders,
            "{exit:?}: the transport was not yet dropped: {between:?} of {holders}"
        );
        assert_unwound(&fixture, &facade, &legacy_before).await;
    }
}

#[tokio::test]
async fn a_transport_surviving_the_owner_drop_keeps_its_listener_and_both_locks_until_it_drops() {
    for exit in EXITS {
        let fixture = Invented::new();
        let legacy_before = fixture.legacy_lock();

        let (survivor, facade) = start_and_drop(&fixture, exit, |composition| {
            let survivor = composition.transport.take().expect("started transport");
            (survivor, Arc::downgrade(&composition.owner().owner()))
        })
        .await;

        assert!(
            timeout(HELD_WINDOW, fixture.directory_released())
                .await
                .is_err(),
            "{exit:?}: the directory was released under a surviving transport"
        );
        assert_eq!(kept(&fixture, &facade), EVERYTHING, "{exit:?}");
        let address = survivor.listen_addr().expect("the surviving address");
        drop(std::net::TcpStream::connect(address).expect("the surviving listener is open"));
        fixture.assert_both_locks_held(&legacy_before).await;

        drop(survivor);

        assert_unwound(&fixture, &facade, &legacy_before).await;
    }
}

/// A FIFO in place of the published listener status. The real transport's last
/// cleanup step reads that file, so its join stays suspended until released.
pub(super) struct StatusHold {
    path: PathBuf,
    stamp: Vec<u8>,
}

impl StatusHold {
    pub(super) fn install(path: PathBuf) -> Self {
        let stamp = std::fs::read(&path).expect("the published listener status");
        std::fs::remove_file(&path).expect("take the status file away");
        nix::unistd::mkfifo(&path, nix::sys::stat::Mode::from_bits_truncate(0o600))
            .expect("hold the status read");
        Self { path, stamp }
    }

    /// Waits until the join is inside its read: a FIFO opens for writing
    /// without blocking only once a reader has it.
    pub(super) async fn join_reached(&self) -> File {
        within(async {
            loop {
                match OpenOptions::new()
                    .write(true)
                    .custom_flags(nix::libc::O_NONBLOCK)
                    .open(&self.path)
                {
                    Ok(writer) => return writer,
                    Err(error) if error.raw_os_error() == Some(nix::libc::ENXIO) => {
                        sleep(POLL).await;
                    }
                    Err(error) => panic!("status hold: {error}"),
                }
            }
        })
        .await
    }

    /// Hands the read the status it expects, and the end of the file.
    pub(super) fn release(&self, mut writer: File) {
        writer
            .write_all(&self.stamp)
            .expect("let the status read finish");
    }
}

impl Drop for StatusHold {
    /// A failed case must not leave a blocking read, which the runtime would
    /// wait for. A reader already there gets a writer and then the end of the
    /// file; a later one finds no file.
    fn drop(&mut self) {
        let writer = OpenOptions::new().read(true).write(true).open(&self.path);
        let _ = std::fs::remove_file(&self.path);
        drop(writer);
    }
}

/// A supervised start, with its owner's event stream, which ends when the owner
/// is sealed, and its facade.
async fn start_watching<T: ?Sized + Send + Sync + 'static>(
    fixture: &Invented,
    facade_of: impl FnOnce(&NativeRuntime) -> Weak<T> + Send + 'static,
) -> (Startup, NativeEvents, Weak<T>) {
    let project = fixture.project.clone();
    let (witnessed, witnesses) = oneshot::channel();
    let mut startup = begin(
        fixture.locks(),
        fixture.listener(),
        fixture.front(),
        move |data| async move {
            let owner = build(project, data).await?;
            let events = owner.follow_events(&caller()).expect("follow the owner");
            assert!(
                witnessed.send((events, facade_of(&owner))).is_ok(),
                "the test takes the witnesses"
            );
            Ok(owner)
        },
    );
    within(startup.wait_ready())
        .await
        .expect("fixture transport started");
    fixture.listener_published().await;
    let (events, facade) = within(witnesses).await.expect("owner witnesses");
    (startup, events, facade)
}

/// Whether the stream has ended, without waiting for it to.
async fn ended(events: &mut NativeEvents) -> bool {
    loop {
        // Outside the budget, for the reason `pending` gives.
        let mut next = pin!(unconstrained(events.next()));
        match poll_fn(|cx| Poll::Ready(next.as_mut().poll(cx))).await {
            Poll::Ready(Some(_)) => {}
            Poll::Ready(None) => return true,
            Poll::Pending => return false,
        }
    }
}

/// The stop is at the transport join: the owner's settlement has not begun, so
/// its event stream has not ended, and both locks are held. The seal of Stop
/// admission closes claims and sets the writer's cutoff, and leaves the stream
/// open.
async fn assert_at_transport_join(
    fixture: &Invented,
    control: &StopControl,
    events: &mut NativeEvents,
    legacy_before: &[Entry],
) {
    assert_eq!(
        *control.stage.lock().expect("stop stage"),
        "peer transport join"
    );
    assert!(
        !ended(events).await,
        "the owner was settled under a held transport join"
    );
    assert!(
        fixture.socket_present(),
        "the daemon socket goes after the transport join, before the owner"
    );
    fixture.assert_both_locks_held(legacy_before).await;
}

/// The positive control of [`ended`]: a stop that goes on does end the stream.
async fn assert_sealed(mut events: NativeEvents) {
    within(async { while events.next().await.is_some() {} }).await;
}

#[tokio::test]
async fn a_wait_cancelled_on_a_held_transport_join_leaves_the_owner_unsettled_until_release() {
    let fixture = Invented::new();
    let legacy_before = fixture.legacy_lock();
    let (mut startup, mut events, facade) =
        start_watching(&fixture, |owner| Arc::downgrade(&owner.owner())).await;
    let hold = StatusHold::install(fixture.status());

    let admitted = Instant::now();
    startup.request_stop(admitted);
    let writer = {
        let mut observer = pin!(startup.wait_stopped());
        pending(observer.as_mut()).await;
        let writer = hold.join_reached().await;
        // Cancelled, at the end of this block, with the join acknowledged.
        pending(observer.as_mut()).await;
        writer
    };
    startup.request_stop(admitted + Duration::from_secs(1));
    assert_at_transport_join(&fixture, &startup.control, &mut events, &legacy_before).await;
    pending(startup.wait_stopped()).await;

    hold.release(writer);

    assert_clean_stop(within(startup.wait_stopped()).await);
    assert_eq!(startup.control.admitted().await, admitted);
    assert_sealed(events).await;
    assert_unwound(&fixture, &facade, &legacy_before).await;
    assert!(!fixture.socket_present());
}

#[tokio::test]
async fn a_dropped_startup_still_joins_the_held_transport_before_it_settles_the_owner() {
    let fixture = Invented::new();
    let legacy_before = fixture.legacy_lock();
    let (startup, mut events, facade) =
        start_watching(&fixture, |owner| Arc::downgrade(&owner.owner())).await;
    let hold = StatusHold::install(fixture.status());
    let control = startup.control.clone();

    // The only observer goes, and its drop is what admits Stop.
    drop(startup);
    let writer = hold.join_reached().await;
    assert_at_transport_join(&fixture, &control, &mut events, &legacy_before).await;

    hold.release(writer);

    assert_sealed(events).await;
    assert_unwound(&fixture, &facade, &legacy_before).await;
    assert!(!fixture.socket_present());
}

fn assert_clean_stop(outcome: &StopResult) {
    let report = outcome
        .as_ref()
        .expect("clean fixture stop")
        .as_ref()
        .expect("built fixture owner");
    assert_eq!(report.failed, 0);
    assert_eq!(report.restart_remaining, 0);
    assert!(report.workspace_outstanding.is_empty());
}

// The paired cases below differ only in whether the test keeps the directory or
// only watches it. Both take it from the composer's own build seam. The
// composer's own share outlives the engine's stop too, until the intake has
// closed; the stop finds only the foreign one.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_extra_directory_owner_after_settlement_keeps_both_locks_until_it_drops() {
    let fixture = Invented::new();
    let legacy_before = fixture.legacy_lock();
    let mut locks = fixture.locks();
    let release = witness(&mut locks.data);
    let project = fixture.project.clone();
    let (keep, kept_directory) = oneshot::channel();
    let mut startup = begin(
        locks,
        fixture.listener(),
        fixture.front(),
        move |data| async move {
            assert!(keep.send(data.clone()).is_ok(), "the test keeps the owner");
            build(project, data).await
        },
    );
    within(startup.wait_ready())
        .await
        .expect("fixture transport started");
    let extra = within(kept_directory).await.expect("the extra owner");

    startup.request_stop(Instant::now());
    let outcome = within(startup.wait_stopped()).await;

    // Writes are settled and storage is closed; only the directory is not free.
    assert!(
        matches!(
            outcome,
            Err(StopFailure::Owner(error))
                if !error.directory_free && error.storage.is_none() && error.settled.is_some()
        ),
        "{outcome:?}"
    );
    assert_eq!(Arc::strong_count(&extra), 1, "every other owner settled");
    assert!(!fixture.status_published());
    // The socket is already gone while both locks still refuse a new start.
    assert!(!fixture.socket_present());
    fixture.assert_both_locks_held(&legacy_before).await;

    // The last holder waits in the witness between the two unlocks.
    let dropping = tokio::task::spawn_blocking(move || drop(extra));
    release
        .ordered_release(
            fixture.root(),
            &fixture.project,
            &fixture.lock_file(),
            &legacy_before,
        )
        .await;
    within(dropping).await.expect("the extra owner dropped");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_watched_directory_owner_after_settlement_leaves_both_locks_free() {
    let fixture = Invented::new();
    let legacy_before = fixture.legacy_lock();
    let project = fixture.project.clone();
    let (watch, watched_directory) = oneshot::channel();
    let mut startup = begin(
        fixture.locks(),
        fixture.listener(),
        fixture.front(),
        move |data| async move {
            assert!(
                watch.send(Arc::downgrade(&data)).is_ok(),
                "the test watches the owner"
            );
            build(project, data).await
        },
    );
    within(startup.wait_ready())
        .await
        .expect("fixture transport started");
    let watched = within(watched_directory).await.expect("the watched owner");

    startup.request_stop(Instant::now());
    assert_clean_stop(within(startup.wait_stopped()).await);

    assert_eq!(watched.strong_count(), 0, "no owner outlives the stop");
    assert!(!fixture.status_published());
    fixture.assert_both_locks_free(&legacy_before).await;
}

// ── E761: an earlier generation's lease at the composer's stop ──────────────

/// The data directory once nothing holds it, as a start would take it.
async fn released_data(fixture: &Invented) -> Arc<DataDir> {
    within(async {
        loop {
            match DataDir::acquire(&fixture.data(), &fixture.holder) {
                Ok(data) => break Arc::new(data),
                Err(DataDirError::Held(_)) => sleep(POLL).await,
                Err(error) => panic!("fixture data lock probe: {error}"),
            }
        }
    })
    .await
}

/// The rows an earlier daemon leaves under a run on `identity`, written as its
/// claim wrote them: task `t1` in progress on agent `a1`, run `r1` running with
/// that identity under a lease whose `local` binding records the same process,
/// and a pending start intent. Through a connection of the test's own, while
/// nothing serves the directory.
async fn leave_running(fixture: &Invented, identity: &ProcessIdentity) {
    let identity = identity.clone();
    let data = released_data(fixture).await;
    let storage = SqliteStorage::open(data.clone(), StorageOptions::default())
        .expect("open the invented data directory");
    storage
        .transaction(caller(), Lane::Maintenance, move |unit| {
            let ClaimOutcome::Granted(lease) = unit.claim_lease(
                &NewLease {
                    task: "t1".into(),
                    agent: "a1".into(),
                    run: "r1".into(),
                },
                0,
            )?
            else {
                panic!("the seeded lease must be granted");
            };
            // A live run keeps its lease across a restart, so discovery needs
            // the original owner's verified local binding.
            let session = unit.begin_restart_session()?;
            let evidence = orch_infra::clock::observe_local_process(identity.pid)
                .expect("observe the invented process");
            unit.reserve_restart_binding(&session, &lease, &evidence)?;
            let mut task = orch_core::test_support::make_task();
            task.id = "t1".into();
            task.status = TaskStatus::InProgress;
            task.assignee = Some("a1".into());
            task.attempts = 1;
            task.max_attempts = 3;
            unit.create(Entity::Task(Box::new(task)))?;
            let mut agent = orch_core::test_support::make_agent();
            agent.id = "a1".into();
            agent.status = AgentStatus::Running;
            agent.current_task = Some("t1".into());
            unit.create(Entity::Agent(Box::new(agent)))?;
            let mut run = orch_core::test_support::make_run();
            run.id = "r1".into();
            run.task_id = "t1".into();
            run.agent_id = "a1".into();
            run.attempt = 1;
            run.status = RunStatus::Running;
            run.pid = Some(identity.pid);
            run.process_start = Some(identity.start.as_str().to_owned());
            unit.create(Entity::Run(Box::new(run)))?;
            unit.add_intent(&IntentPayload::ProcessStart { run: "r1".into() }, 0)?;
            Ok(())
        })
        .await
        .expect("the seeding unit committed");
    storage.close().await.expect("close the seeding connection");
    drop(storage);
    drop(data);
}

/// What the store holds for the seeded run, read through a connection of the
/// test's own while nothing serves: the run's status, its task's, its agent's,
/// and how many leases stand.
async fn stored_rows(fixture: &Invented) -> (RunStatus, TaskStatus, AgentStatus, usize) {
    let data = released_data(fixture).await;
    let storage = SqliteStorage::open(data.clone(), StorageOptions::default())
        .expect("open the invented data directory");
    let view = storage.read(caller()).await.expect("read the fixture data");
    let run = view.get(EntityKind::Run, "r1").await.unwrap().unwrap();
    let task = view.get(EntityKind::Task, "t1").await.unwrap().unwrap();
    let agent = view.get(EntityKind::Agent, "a1").await.unwrap().unwrap();
    let leases = view.read_leases().await.unwrap().len();
    let (Entity::Run(run), Entity::Task(task), Entity::Agent(agent)) =
        (&run.entity, &task.entity, &agent.entity)
    else {
        panic!("the seeded rows")
    };
    let rows = (run.status, task.status, agent.status, leases);
    drop(view);
    storage.close().await.expect("close the reading connection");
    drop((storage, data));
    rows
}

/// A stand-in for an agent an earlier daemon left running, spawned through the
/// process port in a process group of its own, so that the stop's signal to
/// the group reaches it alone. A test that ends before the stop ends it kills
/// it here, so no stand-in outlives its test.
struct StandIn {
    pid: u32,
    exit: ExitSignal,
    armed: bool,
}

impl StandIn {
    fn spawn() -> Self {
        let child = SystemProcessManager
            .spawn("/bin/sleep", &["600".to_owned()], SpawnOptions::default())
            .expect("spawn the stand-in");
        Self {
            pid: child.pid,
            exit: child.exit,
            armed: true,
        }
    }

    /// How the stand-in ended, once the stop has been asked to end it.
    async fn ended(mut self) -> ExitOutcome {
        self.armed = false;
        within(self.exit.wait()).await
    }
}

impl Drop for StandIn {
    fn drop(&mut self) {
        if self.armed {
            SystemProcessManager.kill(self.pid, Signal::Term);
        }
    }
}

/// The kernel identity of `pid`, as a run records it.
fn identity_of(pid: u32) -> ProcessIdentity {
    let ExecutionIdentity::Local {
        boot_id,
        start_ticks,
        ..
    } = orch_infra::clock::observe_local_process(pid).expect("observe the process")
    else {
        panic!("not a local identity")
    };
    ProcessIdentity {
        pid,
        start: ProcessStart::from_recorded(&format!("linux:{boot_id}:{start_ticks}")).unwrap(),
    }
}

/// The composer's own start over the invented directory and its stop. Answers
/// what the owner's stop reported, and the ledger's settled word.
async fn composed_stop(fixture: &Invented) -> (Option<NativeShutdown>, Option<Settled>) {
    let project = fixture.project.clone();
    let mut startup = begin(
        fixture.locks(),
        fixture.listener(),
        fixture.front(),
        move |data| async move { build(project, data).await },
    );
    within(startup.wait_ready())
        .await
        .expect("the composed start");
    fixture.listener_published().await;
    startup.request_stop(Instant::now());
    let report = within(startup.wait_stopped())
        .await
        .as_ref()
        .ok()
        .and_then(|report| report.clone());
    let settled = settled_stop_reply(&startup.control.ledger);
    (report, settled)
}

/// The directory is free and both locks admit a fresh process.
async fn assert_released(fixture: &Invented, legacy_before: &[Entry]) {
    fixture.directory_released().await;
    assert!(!fixture.status_published());
    fixture.assert_both_locks_free(legacy_before).await;
}

/// E761 through the composer, with the real process manager: a recorded `sleep`
/// of its own process group is an identified survivor. The start keeps it; the
/// composer's stop ends it under the shared grace, and the stop is clean. The
/// stored run is then cancelled, its lease gone and the task retried.
#[tokio::test]
async fn an_identified_survivor_is_ended_by_the_composers_stop_and_the_stop_is_clean() {
    let fixture = Invented::new();
    let legacy_before = fixture.legacy_lock();
    let stand_in = StandIn::spawn();
    let identity = identity_of(stand_in.pid);
    let (first, _) = composed_stop(&fixture).await;
    assert_eq!(
        first.map(|report| (report.failed, report.restart_remaining)),
        Some((0, 0))
    );
    leave_running(&fixture, &identity).await;

    let (report, settled) = composed_stop(&fixture).await;
    let report = report.expect("the owner's stop reported");
    assert_eq!(
        (report.failed, report.restart_remaining),
        (0, 0),
        "{report:?}"
    );
    assert!(report.workspace_outstanding.is_empty(), "{report:?}");
    assert_eq!(
        settled,
        Some(Settled::default()),
        "the ledger names a line the stop did not finish cleanly"
    );
    let ended = stand_in.ended().await;
    assert_eq!(ended.signal, Some(15), "the stand-in was not asked to end");
    assert_released(&fixture, &legacy_before).await;
    assert_eq!(
        stored_rows(&fixture).await,
        (
            RunStatus::Cancelled,
            TaskStatus::Retrying,
            AgentStatus::Idle,
            0
        )
    );
}

/// E761 through the composer, the case a stop cannot end: the recorded process
/// is pid 1 with its true identity, alive, so the start keeps the claim, and
/// one no stop may signal. The stop leaves the rows and the lease as they are,
/// and the ledger answers with the seats, runs and collectors lines failed,
/// which makes `daemon.stop` refuse and the process exit 1.
#[tokio::test]
async fn an_earlier_lease_the_stop_cannot_end_keeps_the_stop_unclean() {
    let fixture = Invented::new();
    let legacy_before = fixture.legacy_lock();
    let init = identity_of(1);
    let (first, _) = composed_stop(&fixture).await;
    assert_eq!(
        first.map(|report| (report.failed, report.restart_remaining)),
        Some((0, 0))
    );
    leave_running(&fixture, &init).await;

    let (report, settled) = composed_stop(&fixture).await;
    let report = report.expect("the owner's stop reported");
    assert_eq!(
        (report.restart_remaining, report.failed),
        (1, 0),
        "{report:?}"
    );
    assert_eq!(
        settled,
        Some(Settled {
            failed: vec![
                Line::Seats.name(),
                Line::Runs.name(),
                Line::Collectors.name(),
            ],
            missed: vec![],
        }),
        "the stop must not answer clean"
    );
    assert_released(&fixture, &legacy_before).await;
    assert_eq!(
        stored_rows(&fixture).await,
        (
            RunStatus::Running,
            TaskStatus::InProgress,
            AgentStatus::Running,
            1
        )
    );
}
