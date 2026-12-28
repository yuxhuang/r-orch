//! Inactive native startup custody and E137 transport-first teardown. One latch
//! orders every source of Stop against the steps of the start, and READY is
//! published only with its permit.

use std::future::{Future, poll_fn};
use std::path::PathBuf;
use std::pin::pin;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use orch_core::error::{Error, Result};
use orch_engine::container::{NativeRuntime, NativeShutdown, NativeStopError};
use orch_engine::joined_controls::{Book, Controls, LineEnd, Seen};
use orch_infra::{data_dir::DataDir, storage::remote::FileRemoteStore};
use orch_peer::NativePeerRuntime;
use tokio::runtime::Handle;
use tokio::sync::{Notify, oneshot};
use tokio::task::{JoinError, JoinHandle};
use tokio::time::{Instant, timeout_at};

use crate::lifecycle::Signals;
use crate::ops::authorization::joined_controls::{ledger::Ledger, stop::Control};
use crate::start_locks::StartLocks;

const STOP_BOUND: Duration = Duration::from_secs(19);
/// How long after T0 a Stop still waits for a publication of READY that has
/// begun, so that READY does not follow the answer to that Stop.
const PUBLICATION_BOUND: Duration = Duration::from_secs(1);

type StopResult = std::result::Result<Option<NativeShutdown>, StopFailure>;

#[derive(Debug, thiserror::Error)]
enum StopFailure {
    #[error(transparent)]
    Owner(#[from] NativeStopError),
    #[error("native composition supervisor failed: {0}")]
    Supervisor(#[from] JoinError),
    #[error("native startup failed: {0}")]
    Build(String),
    #[error("native stop incomplete; waiting for {0}")]
    Incomplete(&'static str),
}

struct Listener {
    metadata: FileRemoteStore,
    status: PathBuf,
    address: String,
}

struct Composition {
    transport: Option<NativePeerRuntime>,
    owner: Option<NativeRuntime>,
}

impl Composition {
    fn new(owner: NativeRuntime) -> Self {
        Self {
            transport: None,
            owner: Some(owner),
        }
    }

    fn owner(&self) -> &NativeRuntime {
        self.owner.as_ref().expect("composition owns the runtime")
    }

    async fn prepare(&mut self, listener: Listener) -> Result<()> {
        let owner = self.owner();
        self.transport = Some(
            NativePeerRuntime::prepare_with_worker(
                owner.owner(),
                owner.take_issuer()?,
                listener.metadata,
                listener.status,
                &listener.address,
            )
            .await?,
        );
        Ok(())
    }

    fn install(&mut self) -> Result<()> {
        let transport = self.transport.as_mut().expect("prepared transport");
        let owner = self.owner.as_ref().expect("composition owns the runtime");
        owner.install_transport(
            transport.bridge(),
            transport.execution_authority(),
            transport.take_recovered(),
        )
    }

    #[cfg(test)]
    fn prepared_address(&self) -> Option<std::net::SocketAddr> {
        self.transport
            .as_ref()
            .and_then(NativePeerRuntime::listen_addr)
    }

    /// Only an installed transport starts.
    fn start(&mut self) {
        self.transport.as_mut().expect("prepared transport").start();
    }

    async fn shutdown(mut self, admitted: Instant, control: &StopControl) -> StopResult {
        #[cfg(test)]
        if control
            .reverse_shutdown
            .load(std::sync::atomic::Ordering::Relaxed)
        {
            let outcome = self.join_owner(admitted, control).await;
            self.join_transport(control).await;
            return outcome;
        }
        self.join_transport(control).await;
        self.join_owner(admitted, control).await
    }

    async fn join_transport(&mut self, control: &StopControl) {
        control.reached("peer transport join");
        if let Some(transport) = self.transport.take() {
            transport.shutdown().await;
        }
    }

    async fn join_owner(&mut self, admitted: Instant, control: &StopControl) -> StopResult {
        control.reached("native owner settlement");
        let owner = self.owner.take().expect("composition owns the runtime");
        let mut stop = owner.stop_admitted(admitted);
        Ok(Some(stop.wait().await.clone()?))
    }
}

impl Drop for Composition {
    fn drop(&mut self) {
        // E137 contract 1. Unwind closes peer admission synchronously. Any
        // already-admitted lifecycle work can outlive Drop. The joined path
        // above waits for transport cleanup and then settles the owner.
        drop(self.transport.take());
        drop(self.owner.take());
    }
}

/// The signals that ask a start to stop, as its supervisor watches them.
trait StopSignals: Send + 'static {
    /// The next one. Cancel safe.
    fn recv(&mut self) -> impl Future<Output = ()> + Send;
    /// Whether one is delivered now, without waiting.
    fn try_recv(&mut self) -> bool;
}

impl StopSignals for Signals {
    async fn recv(&mut self) {
        Signals::recv(self).await;
    }

    fn try_recv(&mut self) -> bool {
        Signals::try_recv(self).is_some()
    }
}

/// A synchronous look for a delivered signal. The signal streams are Tokio
/// watches, which answer Pending once the task has spent its cooperative budget,
/// so the look is taken outside that budget.
fn visible(signals: &mut impl StopSignals) -> bool {
    let look = pin!(tokio::task::coop::unconstrained(poll_fn(|_| {
        Poll::Ready(signals.try_recv())
    })));
    look.poll(&mut Context::from_waker(Waker::noop())) == Poll::Ready(true)
}

/// The one latch of a start and its stop. T0 and the loss of ownership are
/// published without a lock (controls rule 2). A step then takes the control
/// mutex, the book below it, and reads both once.
struct StopControl {
    controls: Arc<Controls>,
    control: Mutex<Control>,
    ledger: Ledger,
    notified: Notify,
    stage: Mutex<&'static str>,
    #[cfg(test)]
    reverse_shutdown: std::sync::atomic::AtomicBool,
    #[cfg(test)]
    hooks: Hooks,
}

impl StopControl {
    /// Made before the start takes its locks.
    fn new() -> Self {
        Self {
            controls: Arc::new(Controls::new(|| Instant::now().into_std())),
            control: Mutex::default(),
            ledger: Ledger::default(),
            notified: Notify::new(),
            stage: Mutex::new("startup"),
            #[cfg(test)]
            reverse_shutdown: false.into(),
            #[cfg(test)]
            hooks: Hooks::default(),
        }
    }

    /// The one step of every source of Stop: T0 without a lock, then the
    /// waiters, then the locked step. Answers T0, which only the first call sets.
    fn admit(&self, at: Instant) -> Instant {
        self.controls.fences().publish_stop(at.into_std());
        self.notified.notify_waiters();
        // The future 6.5 synchronous seal belongs before this locked step.
        self.book_step(|control, book, seen| control.lock_stop(book, &self.ledger, seen));
        self.t0().expect("Stop was just published")
    }

    /// Loss of ownership: the loss first, so that no permission is given while
    /// T0 is still missing. Which event reports it is not settled (GAP-5).
    fn lose(&self, at: Instant) -> Instant {
        self.controls.fences().publish_loss();
        self.admit(at)
    }

    fn t0(&self) -> Option<Instant> {
        self.controls.fences().t0().map(Instant::from_std)
    }

    fn lock(&self) -> MutexGuard<'_, Control> {
        self.control.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// One step under the control mutex, on an observation taken under it.
    fn step<T>(&self, step: impl FnOnce(&mut Control, Seen) -> T) -> T {
        let mut control = self.lock();
        let seen = self.controls.fences().see(|| Instant::now().into_std());
        step(&mut control, seen)
    }

    /// A step that needs the book too: the control mutex first.
    fn book_step<T>(&self, step: impl FnOnce(&mut Control, &mut Book, Seen) -> T) -> T {
        let mut control = self.lock();
        self.controls
            .step(|book, seen| step(&mut control, book, seen))
    }

    /// The look before a locked step: a delivered signal is earlier than it.
    fn look(&self, signals: &mut impl StopSignals) {
        if visible(signals) {
            self.admit(Instant::now());
        }
    }

    /// Runs `work` to its end. A signal that arrives meanwhile admits Stop at
    /// once, and the work is never dropped for it.
    async fn watched<T>(&self, signals: &mut impl StopSignals, work: impl Future<Output = T>) -> T {
        let mut work = pin!(work);
        tokio::select! {
            biased;
            () = signals.recv() => {
                self.admit(Instant::now());
                work.await
            }
            done = &mut work => done,
        }
    }

    fn build_returned(&self, built: &Result<NativeRuntime>) {
        let end = match built {
            Ok(_) => LineEnd::Done,
            Err(_) => LineEnd::Failed,
        };
        // A late build is to be parked by the stop steps of 6.6. Until then
        // every returned build takes the ordinary stop.
        self.step(|control, seen| control.build_returned(end, &self.ledger, seen));
    }

    async fn admitted(&self) -> Instant {
        loop {
            let notified = self.notified.notified();
            if let Some(t0) = self.t0() {
                return t0;
            }
            notified.await;
        }
    }

    fn reached(&self, stage: &'static str) {
        *self.stage.lock().expect("composition stop stage") = stage;
    }
}

/// Reports the prepared address, then waits for the test.
#[cfg(test)]
type Pause = (
    oneshot::Sender<Option<std::net::SocketAddr>>,
    oneshot::Receiver<()>,
);

#[cfg(test)]
type StartWrite = (
    orch_core::store::Caller,
    crate::start_locks::tests::lifetime::HeldWrite,
);

/// Points at which a test holds or uses the supervisor. Each is used once.
#[cfg(test)]
#[derive(Default)]
struct Hooks {
    before_install: Mutex<Option<Pause>>,
    /// Between the activation and the use of the READY permit.
    before_ready: Mutex<Option<Pause>>,
    /// A write to enter through the started runtime, before the ready receipt.
    after_start: Mutex<Option<StartWrite>>,
}

#[cfg(test)]
impl Hooks {
    async fn pause(hook: &Mutex<Option<Pause>>, prepared: Option<std::net::SocketAddr>) {
        let hook = hook.lock().expect("supervisor hook").take();
        if let Some((arrived, resume)) = hook {
            arrived.send(prepared).expect("the test waits to arrive");
            resume.await.expect("the test resumes the supervisor");
        }
    }

    async fn enter_held_write(&self, owner: &NativeRuntime) {
        let hook = self.after_start.lock().expect("write hook").take();
        if let Some((caller, held)) = hook {
            crate::start_locks::tests::lifetime::until_entered(
                owner.write(caller, held.work),
                held.entered,
            )
            .await;
        }
    }
}

/// Observes the one startup supervisor. A cancelled wait leaves both the
/// receiver and the owned startup or drain in place.
struct Startup {
    control: Arc<StopControl>,
    ready: oneshot::Receiver<Result<()>>,
    driver: JoinHandle<StopResult>,
    stopped: Option<StopResult>,
}

impl Startup {
    /// `control` is made before the caller takes `locks`. `publish` is the one
    /// publication of READY; it may block.
    fn begin<B, F, P>(
        control: Arc<StopControl>,
        locks: StartLocks,
        listener: Listener,
        signals: impl StopSignals,
        publish: P,
        build: B,
    ) -> Self
    where
        B: FnOnce(Arc<DataDir>) -> F + Send + 'static,
        F: Future<Output = Result<NativeRuntime>> + Send + 'static,
        P: FnOnce() -> Result<()> + Send + 'static,
    {
        let (ready, startup) = oneshot::channel();
        // The directory carries the 1.0 guard, so this one Arc, made before
        // SQLite opens, holds both locks until its last holder drops.
        let driver = tokio::spawn(supervise(
            Arc::new(locks.data),
            listener,
            build,
            publish,
            signals,
            control.clone(),
            ready,
        ));
        Self {
            control,
            ready: startup,
            driver,
            stopped: None,
        }
    }

    async fn wait_ready(&mut self) -> Result<()> {
        (&mut self.ready)
            .await
            .map_err(|_| Error::other("native startup supervisor lost"))?
    }

    fn request_stop(&self, admitted: Instant) {
        self.control.admit(admitted);
    }

    async fn wait_stopped(&mut self) -> &StopResult {
        if self.stopped.is_none() {
            let admitted = self.control.admitted().await;
            self.stopped = Some(
                match timeout_at(admitted + STOP_BOUND, &mut self.driver).await {
                    Ok(outcome) => outcome
                        .map_err(StopFailure::from)
                        .and_then(|outcome| outcome),
                    Err(_) => Err(StopFailure::Incomplete(
                        *self.control.stage.lock().expect("composition stop stage"),
                    )),
                },
            );
        }
        self.stopped.as_ref().expect("recorded stop outcome")
    }
}

impl Drop for Startup {
    fn drop(&mut self) {
        self.request_stop(Instant::now());
    }
}

fn driver_error(error: JoinError) -> Error {
    Error::other(format!("native composition task failed: {error}"))
}

async fn supervise<B, F, P>(
    data: Arc<DataDir>,
    listener: Listener,
    build: B,
    publish: P,
    mut signals: impl StopSignals,
    control: Arc<StopControl>,
    ready: oneshot::Sender<Result<()>>,
) -> StopResult
where
    B: FnOnce(Arc<DataDir>) -> F + Send + 'static,
    F: Future<Output = Result<NativeRuntime>> + Send + 'static,
    P: FnOnce() -> Result<()> + Send + 'static,
{
    control.reached("the begun build");
    control.look(&mut signals);
    if !control.step(|control, seen| control.admit_build(seen)) {
        drop(data);
        let _ = ready.send(Err(Error::other("native startup stopped before build")));
        return Ok(None);
    }
    let handle = Handle::current();
    let build_data = data.clone();
    let mut begun = tokio::task::spawn_blocking(move || handle.block_on(build(build_data)));
    let built = control
        .watched(&mut signals, async {
            tokio::select! {
                biased;
                admitted = control.admitted() => Err(admitted),
                built = &mut begun => Ok(built.map_err(driver_error).and_then(|built| built)),
            }
        })
        .await;
    let built = match built {
        Ok(built) => built,
        Err(admitted) => {
            let returned = control.clone();
            let mut stop = NativeRuntime::stop_begun_build(data, admitted, async move {
                let built = begun.await.map_err(driver_error).and_then(|built| built);
                returned.build_returned(&built);
                built
            });
            let _ = ready.send(Err(Error::other("native startup stopped during build")));
            return Ok(Some(stop.wait().await.clone()?));
        }
    };
    drop(data);
    control.look(&mut signals);
    control.build_returned(&built);
    let owner = match built {
        Ok(owner) => owner,
        Err(error) => {
            let failure = StopFailure::Build(error.to_string());
            let _ = ready.send(Err(error));
            return Err(failure);
        }
    };
    let mut composition = Composition::new(owner);
    control.reached("peer transport preparation");
    control.look(&mut signals);
    let prepared = if control.step(|_, seen| seen.fresh()) {
        control
            .watched(&mut signals, composition.prepare(listener))
            .await
    } else {
        Err(Error::other(
            "native startup stopped before transport preparation",
        ))
    };
    #[cfg(test)]
    Hooks::pause(
        &control.hooks.before_install,
        composition.prepared_address(),
    )
    .await;
    control.look(&mut signals);
    let started = prepared.and_then(|()| {
        control.step(|_, seen| {
            if !seen.fresh() {
                return Err(Error::other(
                    "native startup stopped before transport install",
                ));
            }
            composition.install()
        })?;
        // Installing takes time, so activation observes again. A transport that
        // is installed and never started is a safe exit.
        if !control.book_step(|control, book, seen| control.activate(book, seen)) {
            return Err(Error::other("native startup stopped before activation"));
        }
        composition.start();
        Ok(())
    });
    let admitted = match started {
        Ok(()) => {
            #[cfg(test)]
            control.hooks.enter_held_write(composition.owner()).await;
            #[cfg(test)]
            Hooks::pause(&control.hooks.before_ready, composition.prepared_address()).await;
            control.look(&mut signals);
            if control.step(|control, seen| control.use_ready_permit(seen)) {
                publish_ready(&control, &mut signals, publish, ready).await
            } else {
                let _ = ready.send(Err(Error::other("native startup stopped before READY")));
                control.admit(Instant::now())
            }
        }
        Err(error) => {
            let _ = ready.send(Err(error));
            control.admit(Instant::now())
        }
    };
    Box::pin(composition.shutdown(admitted, &control)).await
}

/// Publishes READY under the permit already taken, then waits for Stop. The
/// publication may block on a stopped terminal or a full pipe, so it has its own
/// thread. It delays neither T0 nor, past [`PUBLICATION_BOUND`], the stop.
async fn publish_ready(
    control: &StopControl,
    signals: &mut impl StopSignals,
    publish: impl FnOnce() -> Result<()> + Send + 'static,
    ready: oneshot::Sender<Result<()>>,
) -> Instant {
    let mut publication = tokio::task::spawn_blocking(publish);
    let ended = control
        .watched(signals, async {
            tokio::select! {
                biased;
                ended = &mut publication => Some(ended),
                t0 = control.admitted() => {
                    timeout_at(t0 + PUBLICATION_BOUND, &mut publication).await.ok()
                }
            }
        })
        .await;
    let published = match ended {
        Some(ended) => ended.map_err(driver_error).and_then(|published| published),
        None => Err(Error::other(
            "native startup stopped while publishing READY",
        )),
    };
    let failed = published.is_err();
    let _ = ready.send(published);
    if failed {
        control.admit(Instant::now())
    } else {
        control.watched(signals, control.admitted()).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ops::authorization::joined_controls::stop::Phase as ControlPhase;
    use crate::start_locks::tests::lifetime::{
        Witness, assert_persisted, contend, held_write, until_entered, witness,
    };
    use crate::start_locks::tests::{Entry, tree};
    use orch_core::store::{Caller, Principal};
    use orch_engine::container::EngineSeams;
    use orch_infra::{
        data_dir::{DataDirError, Holder, LockKind},
        process::EnvSnapshot,
        storage::paths::Paths,
    };
    use std::os::unix::fs::PermissionsExt;
    use std::path::Path;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use tokio::sync::mpsc;
    use tokio::time::{sleep, timeout};

    const PROOF_BOUND: Duration = Duration::from_secs(10);
    const POLL: Duration = Duration::from_millis(5);

    /// Signals a test raises itself: a real one would reach every test in this
    /// process. Its channel spends the cooperative budget as a signal watch does.
    struct Injected(mpsc::UnboundedReceiver<()>);

    impl StopSignals for Injected {
        async fn recv(&mut self) {
            if self.0.recv().await.is_none() {
                std::future::pending::<()>().await;
            }
        }

        fn try_recv(&mut self) -> bool {
            let mut cx = Context::from_waker(Waker::noop());
            matches!(self.0.poll_recv(&mut cx), Poll::Ready(Some(())))
        }
    }

    fn injected() -> (mpsc::UnboundedSender<()>, Injected) {
        let (raise, signals) = mpsc::unbounded_channel();
        (raise, Injected(signals))
    }

    /// A start that nothing signals, with a publication that succeeds at once.
    fn begin<B, F>(locks: StartLocks, listener: Listener, build: B) -> Startup
    where
        B: FnOnce(Arc<DataDir>) -> F + Send + 'static,
        F: Future<Output = Result<NativeRuntime>> + Send + 'static,
    {
        let control = Arc::new(StopControl::new());
        Startup::begin(control, locks, listener, injected().1, || Ok(()), build)
    }

    #[derive(Debug, Clone, Copy)]
    enum Source {
        Signal,
        Owner,
        Waiter,
        Loss,
    }

    const SOURCES: [Source; 4] = [Source::Signal, Source::Owner, Source::Waiter, Source::Loss];

    /// A start whose signals and publication the test holds.
    struct Watched {
        startup: Startup,
        signal: mpsc::UnboundedSender<()>,
        published: Arc<AtomicUsize>,
    }

    fn watched<B, F>(fixture: &Fixture, build: B) -> Watched
    where
        B: FnOnce(Arc<DataDir>) -> F + Send + 'static,
        F: Future<Output = Result<NativeRuntime>> + Send + 'static,
    {
        let (signal, signals) = injected();
        let published = Arc::new(AtomicUsize::new(0));
        let count = published.clone();
        let publish = move || {
            count.fetch_add(1, Ordering::SeqCst);
            Ok(())
        };
        let control = Arc::new(StopControl::new());
        let startup = Startup::begin(
            control,
            fixture.locks(),
            fixture.listener(),
            signals,
            publish,
            build,
        );
        Watched {
            startup,
            signal,
            published,
        }
    }

    /// Raises one source of Stop and hands back the supervisor to join. The
    /// Startup comes back too, unless dropping it is the source, so that no
    /// second source follows.
    fn raise(
        source: Source,
        mut startup: Startup,
        signal: &mpsc::UnboundedSender<()>,
    ) -> (JoinHandle<StopResult>, Option<Startup>) {
        let driver = std::mem::replace(&mut startup.driver, tokio::spawn(async { Ok(None) }));
        match source {
            Source::Signal => signal.send(()).expect("the supervisor holds the signals"),
            Source::Owner => startup.request_stop(Instant::now()),
            Source::Waiter => return (driver, None),
            Source::Loss => {
                startup.control.lose(Instant::now());
            }
        }
        (driver, Some(startup))
    }

    async fn joined(driver: JoinHandle<StopResult>) -> StopResult {
        within(driver).await.expect("the supervisor ends")
    }

    async fn assert_refused(waiter: Option<Startup>, reason: &str) {
        let Some(mut startup) = waiter else {
            return;
        };
        let error = within(startup.wait_ready())
            .await
            .expect_err("the start was stopped")
            .to_string();
        assert!(error.contains(reason), "{error}");
    }

    struct Fixture {
        temp: tempfile::TempDir,
        project: PathBuf,
        data: PathBuf,
        holder: Holder,
    }

    impl Fixture {
        fn new() -> Self {
            let temp = tempfile::tempdir().expect("invented project");
            let project = temp.path().join("project");
            std::fs::create_dir_all(Paths::new(&project).root()).expect("invented project marker");
            let image = project.join("inert-image");
            std::fs::write(&image, b"#!/bin/sh\nexit 97\n").expect("write inert image");
            std::fs::set_permissions(image, std::fs::Permissions::from_mode(0o700))
                .expect("make inert image executable");
            let data = temp.path().join("data");
            let holder = Holder {
                kind: LockKind::Daemon,
                pid: std::process::id(),
                started_at: "synthetic-composer-holder".into(),
                binary_version: "test".into(),
                executable: "/synthetic/orch".into(),
            };
            drop(DataDir::acquire(&data, &holder).expect("initialize invented data lock"));
            Self {
                temp,
                project,
                data,
                holder,
            }
        }

        /// A project that already has a 1.0 lock file, naming an earlier holder.
        fn with_legacy_lock_file() -> Self {
            let fixture = Self::new();
            let file = fixture.lock_file();
            std::fs::write(&file, b"4242\n").expect("invented legacy lock");
            std::fs::set_permissions(file, std::fs::Permissions::from_mode(0o600))
                .expect("make the legacy lock private");
            fixture
        }

        fn root(&self) -> &Path {
            self.temp.path()
        }

        fn lock_file(&self) -> PathBuf {
            Paths::new(&self.project).root().join(".daemon-owner.lock")
        }

        /// Metadata and bytes of the 1.0 lock file alone: listener files around
        /// it change in a composed start.
        fn legacy_lock(&self) -> Vec<Entry> {
            tree(&self.lock_file())
        }

        fn locks(&self) -> StartLocks {
            crate::start_locks::take(
                &Paths::new(&self.project).root(),
                &self.data,
                &self.holder,
                || {
                    // There are no legacy endpoints in this invented project.
                    Ok(false)
                },
            )
            .expect("acquire fixture start locks")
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

        fn start(&self) -> Startup {
            let project = self.project.clone();
            begin(self.locks(), self.listener(), move |data| {
                build(project, data, false)
            })
        }

        /// A start whose build waits, so that a hook is in place before the
        /// supervisor can pass it.
        fn start_gated(&self, locks: StartLocks) -> (Startup, oneshot::Sender<()>) {
            let project = self.project.clone();
            let (open, opened) = oneshot::channel::<()>();
            let startup = begin(locks, self.listener(), move |data| async move {
                opened.await.expect("the test opens the gate");
                build(project, data, false).await
            });
            (startup, open)
        }

        /// Each lock on its own, from a fresh process.
        async fn assert_both_held(&self, legacy_before: &[Entry]) {
            contend(&self.project, "legacy-held").await;
            contend(self.root(), "native-held").await;
            assert_eq!(self.legacy_lock(), legacy_before);
        }

        /// After the held write is released: the order of the two unlocks, both
        /// locks free again, and the write's row on disk.
        async fn assert_released_in_order(&self, witness: Witness, legacy_before: &[Entry]) {
            witness
                .ordered_release(self.root(), &self.project, &self.lock_file(), legacy_before)
                .await;
            assert_persisted(self.locks().data, caller()).await;
        }

        fn assert_held(&self) {
            assert!(matches!(
                DataDir::acquire(&self.data, &self.holder),
                Err(DataDirError::Held(_))
            ));
        }

        async fn released(&self) {
            within(async {
                loop {
                    match DataDir::acquire(&self.data, &self.holder) {
                        Ok(_) => return,
                        Err(DataDirError::Held(_)) => sleep(POLL).await,
                        Err(error) => panic!("fixture directory reacquisition: {error}"),
                    }
                }
            })
            .await;
        }

        async fn listener_published(&self) {
            within(async {
                while !self
                    .status()
                    .try_exists()
                    .expect("read fixture listener status")
                {
                    sleep(POLL).await;
                }
            })
            .await;
        }
    }

    async fn settlement_reached(control: &StopControl) {
        within(async {
            while *control.stage.lock().expect("stop stage") != "native owner settlement" {
                sleep(POLL).await;
            }
        })
        .await;
    }

    /// The composer's bound and the engine's fall due together, so either one
    /// reports it. Any other owner error is a different failure.
    fn assert_bounded_incomplete(outcome: &StopResult, admitted: Instant) {
        assert!(
            admitted.elapsed() >= STOP_BOUND,
            "answered before the original deadline: {outcome:?}"
        );
        match outcome {
            Err(StopFailure::Incomplete("native owner settlement")) => {}
            Err(StopFailure::Owner(error))
                if !error.directory_free
                    && error.storage.as_deref().is_some_and(|waiting| {
                        waiting.starts_with("stop incomplete at its bound")
                    }) => {}
            other => panic!("expected a bounded incomplete stop: {other:?}"),
        }
    }

    fn caller() -> Caller {
        Caller {
            project: "synthetic-composer".into(),
            principal: Principal::Owner {
                identity: "fixture-owner".into(),
            },
        }
    }

    async fn build(project: PathBuf, data: Arc<DataDir>, refuse: bool) -> Result<NativeRuntime> {
        build_checking(project, data, async move {
            if refuse {
                return Err(Error::other("invented post-open check refusal"));
            }
            Ok(())
        })
        .await
    }

    async fn build_checking(
        project: PathBuf,
        data: Arc<DataDir>,
        check: impl Future<Output = Result<()>> + Send + 'static,
    ) -> Result<NativeRuntime> {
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
            move |_| check,
        )
        .await
    }

    async fn within<T>(future: impl Future<Output = T>) -> T {
        timeout(PROOF_BOUND, future)
            .await
            .expect("fixture proof timed out")
    }

    async fn pending<T>(future: impl Future<Output = T>) {
        let mut future = pin!(future);
        assert!(
            poll_fn(|cx| Poll::Ready(future.as_mut().poll(cx)))
                .await
                .is_pending()
        );
    }

    fn assert_clean(outcome: &StopResult) {
        let report = outcome
            .as_ref()
            .expect("clean fixture stop")
            .as_ref()
            .expect("built fixture owner");
        assert_eq!(report.failed, 0);
        assert_eq!(report.restart_remaining, 0);
        assert!(report.workspace_outstanding.is_empty());
    }

    #[tokio::test]
    async fn stop_before_launch_never_calls_builder() {
        let fixture = Fixture::new();
        let mut startup = begin(fixture.locks(), fixture.listener(), |_| async {
            panic!("Stop before launch must prevent calling the builder");
        });
        startup.request_stop(Instant::now());
        assert!(
            within(startup.wait_ready())
                .await
                .expect_err("prelaunch stop")
                .to_string()
                .contains("before build")
        );
        assert!(
            within(startup.wait_stopped())
                .await
                .as_ref()
                .expect("nothing to settle")
                .is_none()
        );
        fixture.released().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 1)]
    async fn stop_during_blocking_build_keeps_custody_through_cancelled_waits() {
        let fixture = Fixture::new();
        let project = fixture.project.clone();
        let (entered, entry) = oneshot::channel();
        let (release, resume) = std::sync::mpsc::channel();
        let mut startup = begin(
            fixture.locks(),
            fixture.listener(),
            move |data| async move {
                entered
                    .send(())
                    .expect("witness independent build capacity");
                resume
                    .recv_timeout(PROOF_BOUND)
                    .expect("resume the blocking fixture builder");
                build(project, data, false).await
            },
        );
        within(entry)
            .await
            .expect("builder reached blocking barrier");
        pending(startup.wait_ready()).await;
        let admitted = Instant::now();
        startup.request_stop(admitted);
        startup.request_stop(admitted + Duration::from_secs(1));
        assert_eq!(startup.control.admitted().await, admitted);
        assert!(
            within(startup.wait_ready())
                .await
                .expect_err("begun build stopped")
                .to_string()
                .contains("during build")
        );
        pending(startup.wait_stopped()).await;
        fixture.assert_held();
        assert!(
            !fixture
                .status()
                .try_exists()
                .expect("check refused listener")
        );
        release
            .send(())
            .expect("build survives cancelled observations");
        assert_clean(within(startup.wait_stopped()).await);
        assert_clean(startup.wait_stopped().await);
        fixture.released().await;
    }

    #[tokio::test]
    async fn joined_transport_clears_listener_before_owner_settlement() {
        let fixture = Fixture::new();
        let project = fixture.project.clone();
        let (entered, entry) = oneshot::channel();
        let (release, resume) = oneshot::channel();
        let mut startup = begin(
            fixture.locks(),
            fixture.listener(),
            move |data| async move {
                let owner = build(project, data, false).await?;
                drop(owner.read(caller(), move |_| {
                    Box::pin(async move {
                        entered.send(()).expect("witness owner read");
                        resume.await.expect("release owner read");
                    })
                }));
                Ok(owner)
            },
        );
        within(startup.wait_ready())
            .await
            .expect("fixture transport started");
        within(entry).await.expect("read callback entered");
        fixture.listener_published().await;
        startup.request_stop(Instant::now());
        pending(startup.wait_stopped()).await;
        settlement_reached(&startup.control).await;
        assert!(
            !fixture
                .status()
                .try_exists()
                .expect("listener status cleared before owner join")
        );
        fixture.assert_held();
        pending(startup.wait_stopped()).await;
        release
            .send(())
            .expect("owner still holds the read callback");
        assert_clean(within(startup.wait_stopped()).await);
        fixture.released().await;
    }

    #[tokio::test]
    async fn reversed_composer_order_blocks_owner_while_real_listener_is_live() {
        let fixture = Fixture::new();
        let mut startup = fixture.start();
        within(startup.wait_ready())
            .await
            .expect("fixture transport started");
        fixture.listener_published().await;
        startup
            .control
            .reverse_shutdown
            .store(true, std::sync::atomic::Ordering::Relaxed);
        let admitted = Instant::now();
        startup.request_stop(admitted);
        settlement_reached(&startup.control).await;
        assert!(
            fixture
                .status()
                .try_exists()
                .expect("the joined-order assertion must fail here")
        );
        fixture.assert_held();
        let result = timeout(STOP_BOUND + PROOF_BOUND, startup.wait_stopped())
            .await
            .expect("bounded reversed-order outcome");
        assert_bounded_incomplete(result, admitted);
        fixture.released().await;
        assert!(
            !fixture
                .status()
                .try_exists()
                .expect("reversed control finally stopped its listener")
        );
    }

    #[tokio::test]
    async fn post_open_refusal_and_panicked_builder_release_directory() {
        for refuse in [true, false] {
            let fixture = Fixture::new();
            let project = fixture.project.clone();
            let mut startup = begin(
                fixture.locks(),
                fixture.listener(),
                move |data| async move {
                    assert!(refuse, "invented builder panic");
                    build(project, data, true).await
                },
            );
            let error = within(startup.wait_ready())
                .await
                .expect_err("fixture build failure");
            assert!(error.to_string().contains(if refuse {
                "post-open check refusal"
            } else {
                "invented builder panic"
            }));
            startup.request_stop(Instant::now());
            assert!(matches!(
                within(startup.wait_stopped()).await,
                Err(StopFailure::Build(_))
            ));
            fixture.released().await;
            assert!(
                !fixture
                    .status()
                    .try_exists()
                    .expect("failed build did not start listener")
            );
        }
    }

    #[tokio::test]
    async fn preparation_refusal_joins_owner_and_releases_directory() {
        let fixture = Fixture::new();
        let project = fixture.project.clone();
        let mut listener = fixture.listener();
        listener.metadata = FileRemoteStore::new(Paths::new(fixture.project.join("other")));
        let mut startup = begin(fixture.locks(), listener, move |data| {
            build(project, data, false)
        });
        assert!(
            within(startup.wait_ready())
                .await
                .expect_err("foreign metadata refuses transport preparation")
                .to_string()
                .contains("metadata identity mismatch")
        );
        assert_clean(within(startup.wait_stopped()).await);
        fixture.released().await;
        assert!(
            !fixture
                .status()
                .try_exists()
                .expect("no refused listener publication")
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn linked_legacy_post_open_refusal_keeps_both_locks() {
        let fixture = Fixture::with_legacy_lock_file();
        let legacy_before = fixture.legacy_lock();
        let project = fixture.project.clone();
        let root = fixture.root().to_owned();
        let (observed, observation) = oneshot::channel();
        let mut startup = begin(
            fixture.locks(),
            fixture.listener(),
            move |data| async move {
                let legacy_root = project.clone();
                build_checking(project, data, async move {
                    contend(&legacy_root, "legacy-held").await;
                    contend(&root, "native-held").await;
                    observed.send(()).expect("report both locks held");
                    Err(Error::other("invented post-open check refusal"))
                })
                .await
            },
        );
        assert!(
            within(startup.wait_ready())
                .await
                .expect_err("the check refuses the start")
                .to_string()
                .contains("post-open check refusal")
        );
        within(observation)
            .await
            .expect("both locks were seen held after the open");
        startup.request_stop(Instant::now());
        assert!(matches!(
            within(startup.wait_stopped()).await,
            Err(StopFailure::Build(_))
        ));
        fixture.released().await;
        assert_eq!(fixture.legacy_lock(), legacy_before);
        contend(&fixture.project, "legacy-free").await;
        contend(fixture.root(), "native-free").await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn dropping_the_composition_during_a_write_keeps_both_start_locks() {
        let fixture = Fixture::with_legacy_lock_file();
        let legacy_before = fixture.legacy_lock();
        let mut locks = fixture.locks();
        let release = witness(&mut locks.data);
        let mut composition = Composition::new(
            build(fixture.project.clone(), Arc::new(locks.data), false)
                .await
                .expect("build fixture owner"),
        );
        composition
            .prepare(fixture.listener())
            .await
            .expect("prepare real transport");
        composition.install().expect("install real transport");
        composition.start();
        fixture.listener_published().await;
        let (held, allow_commit) = held_write();
        until_entered(composition.owner().write(caller(), held.work), held.entered).await;
        drop(composition);
        fixture.assert_both_held(&legacy_before).await;
        allow_commit.send(()).expect("release the writer");
        fixture
            .assert_released_in_order(release, &legacy_before)
            .await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn post_open_failure_during_a_write_keeps_both_start_locks() {
        let fixture = Fixture::with_legacy_lock_file();
        let legacy_before = fixture.legacy_lock();
        let mut locks = fixture.locks();
        let release = witness(&mut locks.data);
        let project = fixture.project.clone();
        let (held, allow_commit) = held_write();
        let mut startup = begin(locks, fixture.listener(), move |data| async move {
            let owner = build(project, data, false).await?;
            until_entered(owner.write(caller(), held.work), held.entered).await;
            // The unpublished runtime drops with this failure.
            Err(Error::other("invented failure after the open"))
        });
        assert!(
            within(startup.wait_ready())
                .await
                .expect_err("fixture build failure")
                .to_string()
                .contains("failure after the open")
        );
        startup.request_stop(Instant::now());
        assert!(matches!(
            within(startup.wait_stopped()).await,
            Err(StopFailure::Build(_))
        ));
        drop(startup);
        fixture.assert_both_held(&legacy_before).await;
        allow_commit.send(()).expect("release the writer");
        fixture
            .assert_released_in_order(release, &legacy_before)
            .await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn discarding_an_incomplete_composed_stop_keeps_both_start_locks() {
        let fixture = Fixture::with_legacy_lock_file();
        let legacy_before = fixture.legacy_lock();
        let mut locks = fixture.locks();
        let release = witness(&mut locks.data);
        let (held, allow_commit) = held_write();
        let (mut startup, open) = fixture.start_gated(locks);
        *startup
            .control
            .hooks
            .after_start
            .lock()
            .expect("write hook") = Some((caller(), held));
        open.send(()).expect("let the build run");
        within(startup.wait_ready())
            .await
            .expect("fixture transport started with an entered write");
        let admitted = Instant::now();
        startup.request_stop(admitted);
        let outcome = timeout(STOP_BOUND + PROOF_BOUND, startup.wait_stopped())
            .await
            .expect("bounded incomplete outcome");
        assert_bounded_incomplete(outcome, admitted);
        drop(startup);
        assert!(
            !fixture
                .status()
                .try_exists()
                .expect("the transport was joined before the owner")
        );
        fixture.assert_both_held(&legacy_before).await;
        allow_commit.send(()).expect("release the writer");
        fixture
            .assert_released_in_order(release, &legacy_before)
            .await;
    }

    #[tokio::test]
    async fn stop_between_preparation_and_install_starts_nothing() {
        let fixture = Fixture::new();
        let (arrive, arrived) = oneshot::channel();
        let (resume, resumed) = oneshot::channel();
        // The current-thread supervisor has not run yet.
        let mut startup = fixture.start();
        *startup
            .control
            .hooks
            .before_install
            .lock()
            .expect("install hook") = Some((arrive, resumed));
        assert!(
            within(arrived)
                .await
                .expect("preparation finished")
                .is_some(),
            "the transport is prepared and bound"
        );
        startup.request_stop(Instant::now());
        pending(startup.wait_stopped()).await;
        resume.send(()).expect("resume the install boundary");
        assert!(
            within(startup.wait_ready())
                .await
                .expect_err("Stop won the install")
                .to_string()
                .contains("before transport install")
        );
        assert_clean(within(startup.wait_stopped()).await);
        fixture.released().await;
        assert!(
            !fixture
                .status()
                .try_exists()
                .expect("a transport never started publishes nothing")
        );
    }

    #[tokio::test]
    async fn unwind_drops_real_transport_before_owner() {
        let fixture = Fixture::new();
        let project = fixture.project.clone();
        let data = Arc::new(fixture.locks().data);
        let listener = fixture.listener();
        let (started, ready) = oneshot::channel();
        let (panic_now, unwind) = oneshot::channel();
        let task = tokio::spawn(async move {
            let mut composition = Composition::new(
                build(project, data, false)
                    .await
                    .expect("build fixture owner"),
            );
            composition
                .prepare(listener)
                .await
                .expect("prepare real transport");
            composition.install().expect("install real transport");
            composition.start();
            let weak = Arc::downgrade(&composition.owner().owner());
            started.send(weak).expect("announce started fixture");
            unwind.await.expect("signal fixture unwind");
            panic!("invented composer panic");
        });
        let weak = within(ready).await.expect("started fixture");
        fixture.listener_published().await;
        panic_now.send(()).expect("unwind the composition");
        assert!(within(task).await.expect_err("fixture panicked").is_panic());
        fixture.released().await;
        assert!(weak.upgrade().is_none());
        assert!(
            !fixture
                .status()
                .try_exists()
                .expect("unwound transport cleared listener")
        );
    }

    #[tokio::test]
    async fn each_source_before_launch_admits_no_build() {
        for source in SOURCES {
            let fixture = Fixture::with_legacy_lock_file();
            let called = Arc::new(AtomicBool::new(false));
            let builder = called.clone();
            let start = watched(&fixture, move |_| async move {
                builder.store(true, Ordering::SeqCst);
                Err(Error::other("no build was admitted"))
            });
            // The current-thread supervisor has not run yet.
            let (driver, waiter) = raise(source, start.startup, &start.signal);
            assert!(
                joined(driver).await.expect("nothing to settle").is_none(),
                "{source:?}"
            );
            assert!(!called.load(Ordering::SeqCst), "{source:?}");
            assert_eq!(start.published.load(Ordering::SeqCst), 0, "{source:?}");
            assert_refused(waiter, "before build").await;
            fixture.released().await;
            contend(&fixture.project, "legacy-free").await;
            contend(fixture.root(), "native-free").await;
        }
    }

    #[tokio::test]
    async fn each_source_during_a_held_build_starts_nothing() {
        for source in SOURCES {
            let fixture = Fixture::new();
            let project = fixture.project.clone();
            let (entered, entry) = oneshot::channel();
            let (release, resume) = oneshot::channel::<()>();
            let start = watched(&fixture, move |data| {
                build_checking(project, data, async move {
                    entered.send(()).expect("report the held build");
                    resume.await.expect("release the held build");
                    Ok(())
                })
            });
            let control = start.startup.control.clone();
            within(entry).await.expect("the build reached its check");
            let (mut driver, waiter) = raise(source, start.startup, &start.signal);
            // T0 does not wait for the build.
            within(control.admitted()).await;
            assert_refused(waiter, "during build").await;
            pending(&mut driver).await;
            fixture.assert_held();
            release.send(()).expect("the build is still owned");
            assert_clean(&joined(driver).await);
            assert!(!control.lock().build_outstanding(), "{source:?}");
            assert_eq!(start.published.load(Ordering::SeqCst), 0, "{source:?}");
            assert!(
                !fixture
                    .status()
                    .try_exists()
                    .expect("no listener publication"),
                "{source:?}"
            );
            fixture.released().await;
        }
    }

    #[tokio::test]
    async fn each_source_after_preparation_starts_nothing() {
        for source in SOURCES {
            let fixture = Fixture::new();
            let project = fixture.project.clone();
            let (arrive, arrived) = oneshot::channel();
            let (resume, resumed) = oneshot::channel();
            let start = watched(&fixture, move |data| build(project, data, false));
            *start
                .startup
                .control
                .hooks
                .before_install
                .lock()
                .expect("install hook") = Some((arrive, resumed));
            assert!(
                within(arrived)
                    .await
                    .expect("preparation finished")
                    .is_some(),
                "the transport is prepared and bound"
            );
            let (driver, waiter) = raise(source, start.startup, &start.signal);
            resume.send(()).expect("resume the install boundary");
            assert_clean(&joined(driver).await);
            assert_refused(waiter, "before transport install").await;
            assert_eq!(start.published.load(Ordering::SeqCst), 0, "{source:?}");
            assert!(
                !fixture
                    .status()
                    .try_exists()
                    .expect("a transport never started publishes nothing"),
                "{source:?}"
            );
            fixture.released().await;
        }
    }

    #[tokio::test]
    async fn a_stop_between_activation_and_ready_withdraws_the_permit() {
        for source in SOURCES {
            let fixture = Fixture::new();
            let project = fixture.project.clone();
            let (entered, entry) = oneshot::channel();
            let (release, resume) = oneshot::channel();
            let (arrive, arrived) = oneshot::channel();
            let (proceed, proceeded) = oneshot::channel();
            let start = watched(&fixture, move |data| async move {
                let owner = build(project, data, false).await?;
                // Holds the owner's settlement, to see the order of the joins.
                drop(owner.read(caller(), move |_| {
                    Box::pin(async move {
                        entered.send(()).expect("witness owner read");
                        resume.await.expect("release owner read");
                    })
                }));
                Ok(owner)
            });
            let control = start.startup.control.clone();
            *control.hooks.before_ready.lock().expect("ready hook") = Some((arrive, proceeded));
            within(arrived).await.expect("activated and started");
            within(entry).await.expect("read callback entered");
            fixture.listener_published().await;
            assert_eq!(control.lock().phase(), ControlPhase::Ready);
            let (driver, waiter) = raise(source, start.startup, &start.signal);
            proceed.send(()).expect("resume before READY");
            settlement_reached(&control).await;
            assert!(
                !fixture
                    .status()
                    .try_exists()
                    .expect("the transport was joined before the owner"),
                "{source:?}"
            );
            fixture.assert_held();
            release
                .send(())
                .expect("owner still holds the read callback");
            assert_clean(&joined(driver).await);
            assert_refused(waiter, "before READY").await;
            assert_eq!(start.published.load(Ordering::SeqCst), 0, "{source:?}");
            fixture.released().await;
        }
    }

    #[tokio::test]
    async fn a_loss_without_t0_already_withdraws_the_permit() {
        let fixture = Fixture::new();
        let project = fixture.project.clone();
        let (arrive, arrived) = oneshot::channel();
        let (proceed, proceeded) = oneshot::channel();
        let start = watched(&fixture, move |data| build(project, data, false));
        let mut startup = start.startup;
        *startup
            .control
            .hooks
            .before_ready
            .lock()
            .expect("ready hook") = Some((arrive, proceeded));
        within(arrived).await.expect("activated and started");
        startup.control.controls.fences().publish_loss();
        assert_eq!(startup.control.t0(), None);
        proceed.send(()).expect("resume before READY");
        assert!(
            within(startup.wait_ready())
                .await
                .expect_err("ownership is lost")
                .to_string()
                .contains("before READY")
        );
        assert_clean(within(startup.wait_stopped()).await);
        assert_eq!(start.published.load(Ordering::SeqCst), 0);
        fixture.released().await;
    }

    #[tokio::test]
    async fn an_uninterrupted_start_publishes_once() {
        let fixture = Fixture::new();
        let project = fixture.project.clone();
        let start = watched(&fixture, move |data| build(project, data, false));
        let mut startup = start.startup;
        within(startup.wait_ready())
            .await
            .expect("READY was published");
        assert_eq!(start.published.load(Ordering::SeqCst), 1);
        fixture.listener_published().await;
        pending(startup.wait_stopped()).await;
        assert_eq!(startup.control.t0(), None);
        startup.request_stop(Instant::now());
        assert_clean(within(startup.wait_stopped()).await);
        assert_eq!(start.published.load(Ordering::SeqCst), 1);
        fixture.released().await;
    }

    #[tokio::test]
    async fn a_stop_after_ready_is_an_ordinary_stop() {
        for source in SOURCES {
            let fixture = Fixture::new();
            let project = fixture.project.clone();
            let mut start = watched(&fixture, move |data| build(project, data, false));
            within(start.startup.wait_ready())
                .await
                .expect("READY was published");
            fixture.listener_published().await;
            let (driver, _waiter) = raise(source, start.startup, &start.signal);
            assert_clean(&joined(driver).await);
            assert_eq!(start.published.load(Ordering::SeqCst), 1, "{source:?}");
            assert!(
                !fixture
                    .status()
                    .try_exists()
                    .expect("listener status cleared"),
                "{source:?}"
            );
            fixture.released().await;
        }
    }

    #[tokio::test]
    async fn a_blocked_publication_does_not_delay_t0() {
        for source in [Source::Signal, Source::Owner] {
            let fixture = Fixture::new();
            let project = fixture.project.clone();
            let (signal, signals) = injected();
            let (entered, entry) = oneshot::channel();
            let (release, blocked) = std::sync::mpsc::channel::<()>();
            let publish = move || {
                entered.send(()).expect("report the publication");
                // Longer than the wait for the whole stop below.
                let _ = blocked.recv_timeout(STOP_BOUND + PROOF_BOUND);
                Ok(())
            };
            let startup = Startup::begin(
                Arc::new(StopControl::new()),
                fixture.locks(),
                fixture.listener(),
                signals,
                publish,
                move |data| build(project, data, false),
            );
            let control = startup.control.clone();
            within(entry).await.expect("publication began");
            let (mut driver, waiter) = raise(source, startup, &signal);
            let t0 = within(control.admitted()).await;
            pending(&mut driver).await;
            // The stop ends while the publication is still blocked.
            assert_clean(&joined(driver).await);
            assert!(t0.elapsed() >= PUBLICATION_BOUND, "{source:?}");
            assert_refused(waiter, "while publishing READY").await;
            release.send(()).expect("the publication is still blocked");
            fixture.released().await;
        }
    }

    #[tokio::test]
    async fn a_failed_publication_stops_the_start() {
        let fixture = Fixture::new();
        let project = fixture.project.clone();
        let mut startup = Startup::begin(
            Arc::new(StopControl::new()),
            fixture.locks(),
            fixture.listener(),
            injected().1,
            || Err(Error::other("invented publication failure")),
            move |data| build(project, data, false),
        );
        assert!(
            within(startup.wait_ready())
                .await
                .expect_err("READY was not published")
                .to_string()
                .contains("invented publication failure")
        );
        // No source of its own: the failure admits the stop.
        assert_clean(within(startup.wait_stopped()).await);
        fixture.released().await;
    }

    #[tokio::test]
    async fn a_visible_signal_is_seen_with_the_task_budget_spent() {
        let (signal, mut signals) = injected();
        signal.send(()).expect("deliver the signal");
        while tokio::task::coop::has_budget_remaining() {
            tokio::task::coop::consume_budget().await;
        }
        assert!(
            !signals.try_recv(),
            "control: the plain look answers Pending"
        );
        assert!(visible(&mut signals));
    }
}
