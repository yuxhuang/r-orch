//! Linux parent of the private installed-image held launch exchange.

use std::collections::{BTreeMap, HashMap};
use std::ffi::OsString;
use std::fs::File;
use std::io::{Read, Write};
use std::os::fd::{AsFd, AsRawFd};
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::MetadataExt;
use std::os::unix::process::{CommandExt, ExitStatusExt};
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, OnceLock, Weak};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use nix::errno::Errno;
use nix::fcntl::{FcntlArg, OFlag, fcntl};
use orch_core::error::{Error, Result};
use orch_core::process::{
    DEFAULT_KILL_GRACE, EnvInheritance, ExitOutcome, ExitSignal, HeldChild, HeldEntry, HeldOwner,
    HeldProcessManager, HeldSpawn, IdentifiedStop, ProcessIdentity, ProcessStart,
    REMOTE_ENV_PASSTHROUGH, SpawnReservation, SpawnedChild, StdioMode, secret_env_names,
};
use orch_core::process::{ProcessManager, Signal};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, oneshot, watch};

use super::gate::{SpawnWork, work::WorkLease};
use super::manager::EnvSnapshot;

const DEADLINE: Duration = Duration::from_secs(10);
const TICK: Duration = Duration::from_millis(5);
/// How long a consuming abort waits for the reaper's proof before it returns
/// [`ReapUnresolved`] to its caller. It bounds the caller's return only, never
/// the child: elapsing is not proof, and the native reaper keeps the child and
/// its admission until its own `wait` succeeds, so the same attempt can be
/// asked again.
const REAP_RETURN: Duration = Duration::from_secs(10);
tokio::task_local! {
    static RELEASE_DEADLINE: tokio::time::Instant;
}

/// Carry the supervision deadline across the synchronous held-owner port.
pub fn with_release_deadline<T>(deadline: tokio::time::Instant, release: impl FnOnce() -> T) -> T {
    RELEASE_DEADLINE.sync_scope(deadline, release)
}

type Registry = Arc<Mutex<HashMap<ProcessIdentity, Weak<Control>>>>;

/// Synthetic E723 P3 boundary counters for one invented fixture. Present only
/// with `test-support`; never part of a normal or release build.
/// One-shot child observations establish presence only.
#[cfg(any(test, feature = "test-support"))]
#[derive(Debug, Clone)]
pub struct WorkChildObservation {
    inner: Arc<WorkChildCounters>,
}

#[cfg(any(test, feature = "test-support"))]
#[derive(Debug)]
struct WorkChildCounters {
    children: std::sync::atomic::AtomicU64,
    armed: std::sync::atomic::AtomicBool,
    /// Set by the first take; kept apart from `armed` so the key stays
    /// reserved while a consumed handle is still armed.
    consumed: std::sync::atomic::AtomicBool,
    record_lock: Mutex<()>,
}

// Test-only pause point inside every real recording critical section on this
// thread. Nothing is installed outside a test body.
#[cfg(test)]
thread_local! {
    static RECORD_GATE: std::cell::RefCell<Option<Box<dyn Fn()>>> =
        const { std::cell::RefCell::new(None) };
}

/// Call from inside a record lock, before the armed check.
#[cfg(test)]
pub(crate) fn pause_record_for_test() {
    RECORD_GATE.with(|gate| {
        if let Some(pause) = &*gate.borrow() {
            pause();
        }
    });
}

/// Run `body` with each real recording critical section entered on this thread
/// paused at `pause`, which runs under the record lock.
#[cfg(test)]
pub(crate) fn with_record_gate_for_test<T>(
    pause: impl Fn() + 'static,
    body: impl FnOnce() -> T,
) -> T {
    struct Clear;
    impl Drop for Clear {
        fn drop(&mut self) {
            RECORD_GATE.with(|gate| *gate.borrow_mut() = None);
        }
    }
    RECORD_GATE.with(|gate| *gate.borrow_mut() = Some(Box::new(pause)));
    let _clear = Clear;
    body()
}

#[cfg(any(test, feature = "test-support"))]
impl WorkChildObservation {
    fn new() -> Self {
        Self {
            inner: Arc::new(WorkChildCounters {
                children: std::sync::atomic::AtomicU64::new(0),
                armed: std::sync::atomic::AtomicBool::new(true),
                consumed: std::sync::atomic::AtomicBool::new(false),
                record_lock: Mutex::new(()),
            }),
        }
    }

    fn with_record_lock<T>(&self, body: impl FnOnce() -> T) -> T {
        let _guard = self
            .inner
            .record_lock
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        body()
    }

    /// Successful work-child creations at the actual child result, before the
    /// bootstrap exchange and before any launch marker can run.
    pub fn children(&self) -> u64 {
        self.with_record_lock(|| {
            self.inner
                .children
                .load(std::sync::atomic::Ordering::SeqCst)
        })
    }

    /// Whether the observation is still armed for its one fixture.
    pub fn is_armed(&self) -> bool {
        self.with_record_lock(|| self.inner.armed.load(std::sync::atomic::Ordering::SeqCst))
    }

    /// Stop counting; the values remain readable for the fixture's records.
    /// Releases this handle's reserved key. An entry of this handle's identity
    /// only is removed; a handle dropped without disarming releases its key
    /// as well.
    pub fn disarm(&self) {
        self.with_record_lock(|| {
            self.inner
                .armed
                .store(false, std::sync::atomic::Ordering::SeqCst);
        });
        unregister_held_work_child(self);
    }

    fn record_child(&self) {
        self.with_record_lock(|| {
            #[cfg(test)]
            pause_record_for_test();
            if self.inner.armed.load(std::sync::atomic::Ordering::SeqCst) {
                self.inner
                    .children
                    .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            }
        });
    }
}

/// Held-route observations by the entry directory identity `(dev, ino)` of the
/// invented workspace. A key stays reserved from registration until its handle
/// disarms or every handle clone drops, so no second observer can overlap a
/// live one. The take is one-shot per registration.
/// An observation entry: its key and the counters it reserves them for.
#[cfg(any(test, feature = "test-support"))]
type HeldWorkChildHook = ((u64, u64), Weak<WorkChildCounters>);

#[cfg(any(test, feature = "test-support"))]
static HELD_WORK_CHILD_HOOKS: Mutex<Vec<HeldWorkChildHook>> = Mutex::new(Vec::new());

/// Open `path` as a directory and key it by the opened directory's `(dev, ino)`,
/// exactly what the held launch checks for the child's cwd. The open itself
/// requires a directory, so a non-directory such as a FIFO fails at once
/// instead of waiting for a writer. Missing and inaccessible paths fail closed.
#[cfg(any(test, feature = "test-support"))]
fn opened_directory_identity(path: &Path) -> Result<(u64, u64)> {
    let directory = nix::fcntl::open(
        path,
        OFlag::O_RDONLY | OFlag::O_DIRECTORY | OFlag::O_CLOEXEC,
        nix::sys::stat::Mode::empty(),
    )
    .map_err(|source| {
        Error::io(
            "Open held work-child observation directory as a directory",
            path,
            std::io::Error::from(source),
        )
    })?;
    let metadata = File::from(directory).metadata().map_err(|source| {
        Error::io(
            "Read held work-child observation directory identity",
            path,
            source,
        )
    })?;
    Ok((metadata.dev(), metadata.ino()))
}

/// Drop entries whose handles are all gone, then return the live one for `key`.
#[cfg(any(test, feature = "test-support"))]
fn live_held_work_child_hook(
    hooks: &mut Vec<HeldWorkChildHook>,
    key: (u64, u64),
) -> Option<Arc<WorkChildCounters>> {
    hooks.retain(|(_, hooked)| hooked.strong_count() > 0);
    hooks
        .iter()
        .find(|(hooked, _)| *hooked == key)
        .and_then(|(_, hooked)| hooked.upgrade())
}

/// Arm the E723 P3 held-route work-child counter for the next held spawn into
/// `entry_dir`. One-shot; the handle stays readable through teardown.
/// Test-support only. Registration fails closed when the directory cannot be
/// opened, and a second live registration for the same identity is refused.
#[cfg(any(test, feature = "test-support"))]
pub fn observe_held_work_children(entry_dir: &Path) -> Result<WorkChildObservation> {
    let identity = opened_directory_identity(entry_dir)?;
    let observation = WorkChildObservation::new();
    let mut hooks = HELD_WORK_CHILD_HOOKS
        .lock()
        .unwrap_or_else(|error| error.into_inner());
    if live_held_work_child_hook(&mut hooks, identity).is_some() {
        return Err(Error::invalid_arguments(
            "duplicate live held work-child observation for this directory identity",
        ));
    }
    hooks.push((identity, Arc::downgrade(&observation.inner)));
    Ok(observation)
}

/// Take the live registration for `identity` if it has not been taken. The key
/// stays reserved; the entry goes when its handle disarms or drops.
#[cfg(any(test, feature = "test-support"))]
fn take_held_work_child_hook(identity: (u64, u64)) -> Option<WorkChildObservation> {
    let mut hooks = HELD_WORK_CHILD_HOOKS
        .lock()
        .unwrap_or_else(|error| error.into_inner());
    let inner = live_held_work_child_hook(&mut hooks, identity)?;
    let observation = WorkChildObservation { inner };
    if observation
        .inner
        .consumed
        .load(std::sync::atomic::Ordering::SeqCst)
    {
        return None;
    }
    observation
        .inner
        .consumed
        .store(true, std::sync::atomic::Ordering::SeqCst);
    Some(observation)
}

#[cfg(any(test, feature = "test-support"))]
fn unregister_held_work_child(observation: &WorkChildObservation) {
    let mut hooks = HELD_WORK_CHILD_HOOKS
        .lock()
        .unwrap_or_else(|error| error.into_inner());
    hooks.retain(|(_, hooked)| {
        hooked
            .upgrade()
            .is_none_or(|hooked| !Arc::ptr_eq(&hooked, &observation.inner))
    });
}

/// Synthetic E723 P3 boundary counter for the ordinary (immediate) spawn
/// route. Present only with `test-support`; never part of a normal or release
/// build. One registry here counts successful `Command::spawn` results for an
/// armed command, so an unintended fallback cannot evade the count.
/// One-shot child observations establish presence only.
#[cfg(any(test, feature = "test-support"))]
#[derive(Debug, Clone)]
pub struct OrdinaryWorkSpawnObservation {
    inner: Arc<OrdinaryWorkSpawnCounters>,
}

#[cfg(any(test, feature = "test-support"))]
#[derive(Debug)]
struct OrdinaryWorkSpawnCounters {
    children: std::sync::atomic::AtomicU64,
    armed: std::sync::atomic::AtomicBool,
    /// Set by the first take; kept apart from `armed` so the key stays
    /// reserved while a consumed handle is still armed.
    consumed: std::sync::atomic::AtomicBool,
    record_lock: Mutex<()>,
}

#[cfg(any(test, feature = "test-support"))]
impl OrdinaryWorkSpawnObservation {
    fn new() -> Self {
        Self {
            inner: Arc::new(OrdinaryWorkSpawnCounters {
                children: std::sync::atomic::AtomicU64::new(0),
                armed: std::sync::atomic::AtomicBool::new(true),
                consumed: std::sync::atomic::AtomicBool::new(false),
                record_lock: Mutex::new(()),
            }),
        }
    }

    fn with_record_lock<T>(&self, body: impl FnOnce() -> T) -> T {
        let _guard = self
            .inner
            .record_lock
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        body()
    }

    /// Successful ordinary-route child creations for the armed command.
    pub fn children(&self) -> u64 {
        self.with_record_lock(|| {
            self.inner
                .children
                .load(std::sync::atomic::Ordering::SeqCst)
        })
    }

    /// Whether the observation is still armed for its one fixture.
    pub fn is_armed(&self) -> bool {
        self.with_record_lock(|| self.inner.armed.load(std::sync::atomic::Ordering::SeqCst))
    }

    /// Stop counting; the values remain readable for the fixture's records.
    /// Releases this handle's reserved key. An entry of this handle's identity
    /// only is removed; a handle dropped without disarming releases its key
    /// as well.
    pub fn disarm(&self) {
        self.with_record_lock(|| {
            self.inner
                .armed
                .store(false, std::sync::atomic::Ordering::SeqCst);
        });
        unregister_ordinary_work_spawn(self);
    }

    pub(crate) fn record_child(&self) {
        self.with_record_lock(|| {
            #[cfg(test)]
            pause_record_for_test();
            if self.inner.armed.load(std::sync::atomic::Ordering::SeqCst) {
                self.inner
                    .children
                    .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            }
        });
    }
}

/// Ordinary-route observations keyed by the exact command string of the
/// invented fake agent. A key stays reserved from registration until its handle
/// disarms or every handle clone drops. The take is one-shot per registration.
/// Lives beside the held registry so the reviewed isolation ledger row for
/// this file covers both.
#[cfg(any(test, feature = "test-support"))]
static ORDINARY_WORK_SPAWN_HOOKS: Mutex<Vec<(String, Weak<OrdinaryWorkSpawnCounters>)>> =
    Mutex::new(Vec::new());

/// Drop entries whose handles are all gone, then return the live one for `key`.
#[cfg(any(test, feature = "test-support"))]
fn live_ordinary_work_spawn_hook(
    hooks: &mut Vec<(String, Weak<OrdinaryWorkSpawnCounters>)>,
    key: &str,
) -> Option<Arc<OrdinaryWorkSpawnCounters>> {
    hooks.retain(|(_, hooked)| hooked.strong_count() > 0);
    hooks
        .iter()
        .find(|(hooked, _)| hooked == key)
        .and_then(|(_, hooked)| hooked.upgrade())
}

/// Arm the E723 P3 ordinary-route work-child counter for the next `spawn_with`
/// of the exact command `command`. One-shot; the handle stays readable through
/// teardown. Test-support only. A second live registration for the same
/// command is refused.
#[cfg(any(test, feature = "test-support"))]
pub fn observe_ordinary_work_spawns(command: &str) -> Result<OrdinaryWorkSpawnObservation> {
    let observation = OrdinaryWorkSpawnObservation::new();
    let mut hooks = ORDINARY_WORK_SPAWN_HOOKS
        .lock()
        .unwrap_or_else(|error| error.into_inner());
    if live_ordinary_work_spawn_hook(&mut hooks, command).is_some() {
        return Err(Error::invalid_arguments(
            "duplicate live ordinary work-spawn observation for this command",
        ));
    }
    hooks.push((command.to_string(), Arc::downgrade(&observation.inner)));
    Ok(observation)
}

/// Take the live registration for `command` if it has not been taken. The key
/// stays reserved; the entry goes when its handle disarms or drops.
#[cfg(any(test, feature = "test-support"))]
pub(crate) fn take_ordinary_work_spawn_hook(command: &str) -> Option<OrdinaryWorkSpawnObservation> {
    let mut hooks = ORDINARY_WORK_SPAWN_HOOKS
        .lock()
        .unwrap_or_else(|error| error.into_inner());
    let inner = live_ordinary_work_spawn_hook(&mut hooks, command)?;
    let observation = OrdinaryWorkSpawnObservation { inner };
    if observation
        .inner
        .consumed
        .load(std::sync::atomic::Ordering::SeqCst)
    {
        return None;
    }
    observation
        .inner
        .consumed
        .store(true, std::sync::atomic::Ordering::SeqCst);
    Some(observation)
}

#[cfg(any(test, feature = "test-support"))]
fn unregister_ordinary_work_spawn(observation: &OrdinaryWorkSpawnObservation) {
    let mut hooks = ORDINARY_WORK_SPAWN_HOOKS
        .lock()
        .unwrap_or_else(|error| error.into_inner());
    hooks.retain(|(_, hooked)| {
        hooked
            .upgrade()
            .is_none_or(|hooked| !Arc::ptr_eq(&hooked, &observation.inner))
    });
}

/// Explicitly supplied installed image and launch budget. No PATH discovery or
/// immediate-spawn fallback. This remains inactive until lifecycle assembly.
pub struct LinuxHeldProcessManager {
    image: Arc<File>,
    environment: Option<EnvSnapshot>,
    work: Arc<SpawnWork>,
    slots: Arc<Semaphore>,
    children: Registry,
    capacity: usize,
    reap_return: Duration,
    /// The one absolute cutoff of an ordered shutdown, shared with every
    /// child's reaper. Unset until [`Self::begin_shutdown_grace`].
    shutdown: Arc<OnceLock<Instant>>,
    shutdown_grace: Duration,
    /// The test seam for a launch's whole-reply deadline, independent of the
    /// production bootstrap windows.
    #[cfg(any(test, feature = "test-support"))]
    launch_deadline: Option<Duration>,
    #[cfg(any(test, feature = "test-support"))]
    faults: Arc<ReapFaults>,
    #[cfg(test)]
    hooks: Arc<Hooks>,
}

impl LinuxHeldProcessManager {
    fn registered(&self, identity: &ProcessIdentity) -> Option<Arc<Control>> {
        self.children
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(identity)
            .and_then(Weak::upgrade)
    }

    /// Retain cleanup across a release/delivery transaction. Assembly disarms
    /// only after ordinary supervision accepts the exact child's handle.
    fn owned_control(&self, identity: &ProcessIdentity) -> Result<Arc<Control>> {
        self.registered(identity)
            .filter(|control| !control.reaped.load(Ordering::SeqCst))
            .ok_or_else(|| Error::other("held child is not owned"))
    }
    /// A cleanup guard for this exact child. It can be taken again for as long
    /// as the native reaper owns the child, so a caller that was told the reap
    /// is unresolved can ask again for the same attempt.
    pub fn retain_child(&self, identity: &ProcessIdentity) -> Result<ReleasedChildGuard> {
        Ok(ReleasedChildGuard {
            control: Some(self.owned_control(identity)?),
            identity: identity.clone(),
        })
    }

    /// The original children whose consuming abort returned [`ReapUnresolved`]
    /// and whose reaper still has no proof. Each is still owned, with its
    /// admission, by its native reaper, and [`Self::retain_child`] takes it up
    /// again. Never a statement that a child is gone.
    pub fn unresolved_reaps(&self) -> Vec<ProcessIdentity> {
        let children = self.children.lock().unwrap_or_else(|e| e.into_inner());
        let mut pending: Vec<_> = children
            .iter()
            .filter(|(_, control)| {
                control.upgrade().is_some_and(|control| {
                    control.unresolved.load(Ordering::SeqCst)
                        && !control.reaped.load(Ordering::SeqCst)
                })
            })
            .map(|(identity, _)| identity.clone())
            .collect();
        pending.sort_by(|a, b| (a.pid, a.start.as_str()).cmp(&(b.pid, b.start.as_str())));
        pending
    }

    /// Bind before release; the capability retains the original native worker,
    /// never a subsequent child selected by the same numeric PID.
    pub fn supervisor_for(&self, identity: &ProcessIdentity) -> Result<Arc<dyn ProcessManager>> {
        let control = self.owned_control(identity)?;
        {
            let _transition = control.transition.lock().unwrap_or_else(|e| e.into_inner());
            if control.released.load(Ordering::SeqCst)
                || control.signal_closed.load(Ordering::SeqCst)
                || control.exit.try_get().is_some()
            {
                return Err(Error::other("supervision must bind a live held child"));
            }
        }
        Ok(Arc::new(BoundSupervisor {
            identity: identity.clone(),
            control,
        }))
    }

    pub fn is_closed(&self) -> bool {
        self.work.is_sealed()
    }

    pub fn capacity(&self) -> usize {
        self.capacity
    }

    pub fn new(
        image: &Path,
        environment: Option<EnvSnapshot>,
        work: Arc<SpawnWork>,
        capacity: usize,
    ) -> Result<Self> {
        if !image.is_absolute() || capacity == 0 || capacity > Semaphore::MAX_PERMITS {
            return Err(Error::invalid_arguments(
                "held image and capacity must be explicit",
            ));
        }
        let image = File::open(image).map_err(io_error)?;
        let metadata = image.metadata().map_err(io_error)?;
        if !metadata.is_file()
            || metadata.mode() & 0o111 == 0
            || metadata.mode() & 0o022 != 0
            || (metadata.uid() != 0 && metadata.uid() != nix::unistd::geteuid().as_raw())
        {
            return Err(Error::invalid_arguments("untrusted held image"));
        }
        Ok(Self {
            image: Arc::new(image),
            environment,
            work,
            slots: Arc::new(Semaphore::new(capacity)),
            children: Arc::default(),
            capacity,
            reap_return: REAP_RETURN,
            shutdown: Arc::default(),
            shutdown_grace: DEFAULT_KILL_GRACE,
            #[cfg(any(test, feature = "test-support"))]
            launch_deadline: None,
            #[cfg(any(test, feature = "test-support"))]
            faults: Arc::default(),
            #[cfg(test)]
            hooks: Arc::default(),
        })
    }

    /// How long a caller waits for the native reaper's proof before it is
    /// returned [`ReapUnresolved`]. Every wait this manager offers a caller is
    /// bounded by it (plus the stop grace where the caller asked for one).
    pub fn return_bound(&self) -> Duration {
        self.reap_return
    }

    /// A shorter caller return for fixtures. It bounds the return of a
    /// consuming abort only, never what counts as proof.
    #[cfg(any(test, feature = "test-support"))]
    #[must_use]
    pub fn with_reap_return(mut self, bound: Duration) -> Self {
        self.reap_return = bound;
        self
    }

    /// Start the grace of an ordered shutdown and return its absolute cutoff,
    /// [`DEFAULT_KILL_GRACE`] from the first call. A later call returns the same
    /// instant and never extends it. Nothing calls this unless a shutdown opts
    /// in; without it a seal or an abort kills at once.
    ///
    /// Each released child's reaper sends TERM to its own process group, and
    /// until the cutoff neither a seal of the [`SpawnWork`] nor an abort (a
    /// [`ReleasedChildGuard`] drop, abort or proof request) kills it. At the
    /// cutoff the reaper kills the group and waits for the child. A child that
    /// is not released is ended at once, and no child is released afterwards.
    /// An explicit stop or signal for a child still acts as before; a stop can
    /// bring its kill forward and never past the cutoff.
    ///
    /// The caller arms this before it seals or aborts for the same shutdown:
    /// a trigger the reaper acts on first kills at once. Waits keep their own
    /// bounds, so an abort made during the grace can return [`ReapUnresolved`]
    /// while the child is still ending.
    pub fn begin_shutdown_grace(&self) -> Instant {
        self.begin_shutdown_grace_at(Instant::now())
    }

    /// Use the owner's admission instant so the process and writer cutoffs
    /// stay aligned even if observing the stop takes time.
    pub fn begin_shutdown_grace_at(&self, admitted: Instant) -> Instant {
        *self.shutdown.get_or_init(|| admitted + self.shutdown_grace)
    }

    /// A shorter grace for fixtures. It changes only the cutoff's distance.
    #[cfg(any(test, feature = "test-support"))]
    #[must_use]
    pub fn with_shutdown_grace(mut self, grace: Duration) -> Self {
        self.shutdown_grace = grace;
        self
    }

    /// How long a native launch may take, from its first poll, to answer its
    /// caller: three bootstrap exchange windows ([`DEADLINE`] each) and the
    /// return bound as slack for scheduling and admission. It bounds the
    /// caller's wait for the reply only: past it the caller is returned a
    /// refusal and the launch's record, and the native thread keeps whatever it
    /// created.
    pub fn launch_bound(&self) -> Duration {
        #[cfg(any(test, feature = "test-support"))]
        if let Some(bound) = self.launch_deadline {
            return bound;
        }
        DEADLINE.saturating_mul(3).saturating_add(self.reap_return)
    }

    /// A shorter reply deadline for fixtures, independent of the bootstrap
    /// exchange windows, so a test can hold the native sender open past it.
    #[cfg(any(test, feature = "test-support"))]
    #[must_use]
    pub fn with_launch_bound(mut self, bound: Duration) -> Self {
        self.launch_deadline = Some(bound);
        self
    }

    /// Hold every work slot a launch could wait on, so the next launch queues
    /// at its work admission before any native thread exists. Dropping the
    /// result releases them.
    #[cfg(any(test, feature = "test-support"))]
    pub async fn saturate_work(&self) -> WorkSaturation {
        let mut held = Vec::new();
        while let Ok(Some(lease)) = tokio::time::timeout(Duration::ZERO, self.work.enter()).await {
            held.push(lease);
        }
        WorkSaturation { held }
    }

    /// The deterministic reaper faults of this manager's children.
    #[cfg(any(test, feature = "test-support"))]
    pub fn reap_faults(&self) -> Arc<ReapFaults> {
        self.faults.clone()
    }

    /// Read the exact held owner's advisory without waiting or signaling it.
    #[cfg(any(test, feature = "test-support"))]
    pub fn held_advisory_state(
        &self,
        identity: &ProcessIdentity,
    ) -> Result<orch_core::process::ExitState> {
        self.owned_control(identity).map(|owner| owner.exit.state())
    }
}

/// The work slots [`LinuxHeldProcessManager::saturate_work`] holds.
#[cfg(any(test, feature = "test-support"))]
pub struct WorkSaturation {
    held: Vec<WorkLease>,
}
#[cfg(any(test, feature = "test-support"))]
impl WorkSaturation {
    pub fn slots(&self) -> usize {
        self.held.len()
    }
}

/// What is known of one original held child's definitive reap. It is the
/// native reaper's own evidence, separate from the advisory [`ExitSignal`]:
/// that signal keeps its first outcome, including an empty one published by an
/// inconclusive wait, and reads as empty when its notifier is dropped. This
/// evidence is published once, only after the reaper's `wait` returned the
/// child's status and its admission was returned. Silence, a timeout, a
/// cancelled request or a replacement child that reuses the number are never
/// proof (ADR 0030 keeps the advisory signal's first outcome).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Completion {
    /// No proof yet. A failed `wait` that the reaper retries stays here.
    Pending,
    /// The reaper reaped this child. The outcome is affirmed.
    Reaped(ExitOutcome),
    /// The reaper ended without proving anything. This is not evidence that
    /// the child is gone, and the caller keeps whatever it holds.
    Lost,
}

/// A handle on the definitive completion of exactly one held child, bound to
/// its identity. Each child has its own channel, so another child that reuses
/// the number can never prove it.
#[derive(Debug, Clone)]
pub struct OriginalCompletion {
    identity: ProcessIdentity,
    rx: watch::Receiver<Completion>,
    signalled_by_shutdown: Arc<AtomicBool>,
}
impl OriginalCompletion {
    pub fn identity(&self) -> &ProcessIdentity {
        &self.identity
    }

    /// The evidence as it stands, read without waiting. A reaper that ended
    /// without publishing is [`Completion::Lost`], never `Pending`.
    pub fn state(&self) -> Completion {
        proof_state(&self.rx)
    }

    /// Whether ordered shutdown signalled this exact child before its reap.
    pub fn signalled_by_shutdown(&self) -> bool {
        matches!(self.state(), Completion::Reaped(_))
            && self.signalled_by_shutdown.load(Ordering::Acquire)
    }

    /// Wait for the proof for at most `bound`. It returns
    /// [`Completion::Reaped`] or [`Completion::Lost`] as soon as either is the
    /// evidence, however many reap observations fail first, and at the bound
    /// whatever the evidence is then (`Pending` unless it just changed). No
    /// wait on the proof is unbounded for a caller. Dropping the future leaves
    /// the evidence unchanged, and the bound is for the caller's return only:
    /// it is never a reason to think the child is gone.
    pub async fn wait_within(&self, bound: Duration) -> Completion {
        self.wait_until(tokio::time::Instant::now() + bound).await
    }

    async fn wait_until(&self, deadline: tokio::time::Instant) -> Completion {
        match tokio::time::timeout_at(deadline, proof_wait(&self.rx)).await {
            Ok(state) => state,
            Err(_) => self.state(),
        }
    }
}

/// The proof as it stands. Closed first: a reaper that publishes and then ends
/// between the two reads is seen as having published, and one that ended
/// without publishing is `Lost`, never `Pending`.
fn proof_state(rx: &watch::Receiver<Completion>) -> Completion {
    let closed = rx.has_changed().is_err();
    match *rx.borrow() {
        Completion::Pending if closed => Completion::Lost,
        state => state,
    }
}

/// Wait for a decisive proof ([`Completion::Reaped`] or [`Completion::Lost`]).
/// It never times out by itself, so it stays private: every caller bounds it.
async fn proof_wait(rx: &watch::Receiver<Completion>) -> Completion {
    let mut rx = rx.clone();
    loop {
        match *rx.borrow_and_update() {
            Completion::Pending => {}
            state => return state,
        }
        if rx.changed().await.is_err() {
            return proof_state(&rx);
        }
    }
}

/// A caller was returned without the definitive proof of an original child.
/// It is never evidence either way. [`Completion::Pending`]: the reaper still
/// owns the unreaped child and its admission and keeps retrying its own
/// `wait`; the caller keeps whatever it holds, writes nothing terminal, and may
/// ask again for the same attempt.
/// [`Completion::Lost`]: the reaper ended without proof, so there is nothing
/// left to ask.
///
/// It carries the original child's proof capability, so a consuming return
/// loses nothing: the reaper may finish, return its admission, publish and drop
/// its registry entry before the caller asks again, and
/// [`Self::prove_within`] still gets that definitive proof, or the definitive
/// refusal if the reaper ended without any. The capability belongs to this
/// native attempt only; it is neither the durable run lease nor a settlement.
#[derive(Debug, Clone)]
pub struct ReapUnresolved {
    pub identity: ProcessIdentity,
    pub state: Completion,
    completion: OriginalCompletion,
    /// The refusal this unresolved reap followed, when there was one.
    refusal: Option<Arc<str>>,
}
impl PartialEq for ReapUnresolved {
    fn eq(&self, other: &Self) -> bool {
        self.identity == other.identity && self.state == other.state
    }
}
impl Eq for ReapUnresolved {}
impl ReapUnresolved {
    fn new(completion: OriginalCompletion, state: Completion) -> Self {
        Self {
            identity: completion.identity.clone(),
            state,
            completion,
            refusal: None,
        }
    }

    /// This unresolved reap as an [`Error`] that also keeps `cause`, the
    /// refusal that made the caller abort the child. The typed capability is
    /// unchanged ([`Self::of`] finds it) and the refusal is not lost behind it.
    pub fn after(mut self, cause: &Error) -> Error {
        self.refusal = Some(cause.to_string().into());
        self.into()
    }

    /// The refusal this unresolved reap followed, if it kept one.
    pub fn refusal(&self) -> Option<&str> {
        self.refusal.as_deref()
    }

    /// The unresolved result inside an [`Error`], if that is what it is.
    pub fn of(error: &Error) -> Option<&Self> {
        match error {
            Error::Io { source, .. } => source.get_ref()?.downcast_ref::<Self>(),
            _ => None,
        }
    }

    /// The original child's proof capability, retained across the consuming
    /// return and the native registry's removal of the child.
    pub fn completion(&self) -> &OriginalCompletion {
        &self.completion
    }

    /// Ask again, for at most `bound`, whether this exact child's reaper has
    /// the proof. Proof that arrived after the consuming return is returned as
    /// it stands, with no registry lookup and no signal. At the bound, or if
    /// the reaper ended without proof, the result is a fresh
    /// [`ReapUnresolved`] for the same child: never a reap.
    pub async fn prove_within(&self, bound: Duration) -> Result<ExitOutcome> {
        match self.completion.wait_within(bound).await {
            Completion::Reaped(outcome) => Ok(outcome),
            state => Err(Self {
                refusal: self.refusal.clone(),
                ..Self::new(self.completion.clone(), state)
            }
            .into()),
        }
    }
}
impl std::fmt::Display for ReapUnresolved {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self.state {
            Completion::Lost => {
                write!(f, "child reap unavailable: the reaper ended without proof")?
            }
            _ => write!(f, "child reap unresolved; custody and admission retained")?,
        }
        match &self.refusal {
            Some(refusal) => write!(f, " (after refusal: {refusal})"),
            None => Ok(()),
        }
    }
}
impl std::error::Error for ReapUnresolved {}
impl From<ReapUnresolved> for Error {
    fn from(unresolved: ReapUnresolved) -> Self {
        let kind = match unresolved.state {
            Completion::Lost => std::io::ErrorKind::Other,
            _ => std::io::ErrorKind::TimedOut,
        };
        Error::Io {
            context: unresolved.to_string(),
            path: None,
            source: std::io::Error::new(kind, unresolved),
        }
    }
}

/// What a failed held launch proves about the child it may have created. A
/// failure with neither proof carries no evidence at all: a launch may have
/// happened and the caller keeps whatever custody it holds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LaunchEvidence {
    /// No child process was created and none can exist: the failure came
    /// before the process was spawned, or the spawn itself failed.
    NeverLaunched,
    /// A child was created, then killed, and its definitive reap proof was
    /// published (and its admission returned) before the failure was returned.
    LaunchedAndReaped,
}

/// A failed held launch together with what it proves. The unmarked error is the
/// port's own; [`Self::into_error`] marks it for a caller that must tell the
/// demonstrably pre-spawn failure from one where a launch is possible.
#[derive(Debug)]
pub struct LaunchFailure {
    pub error: Error,
    pub evidence: Option<LaunchEvidence>,
}
impl LaunchFailure {
    fn never(error: Error) -> Self {
        Self {
            error,
            evidence: Some(LaunchEvidence::NeverLaunched),
        }
    }

    fn reaped(error: Error) -> Self {
        Self {
            error,
            evidence: Some(LaunchEvidence::LaunchedAndReaped),
        }
    }

    fn unknown(error: Error) -> Self {
        Self {
            error,
            evidence: None,
        }
    }

    /// The error a caller outside this crate's port receives: marked with
    /// [`LaunchRefused`] exactly when the evidence is proven, otherwise the
    /// bare error, which means a launch may have happened.
    pub fn into_error(self) -> Error {
        match self.evidence {
            Some(evidence) => LaunchRefused::mark(evidence, self.error),
            None => self.error,
        }
    }
}

/// The marker of a failed launch whose state is proven ([`LaunchEvidence`]),
/// carried inside an [`Error`] like [`ReapUnresolved`]. It reads exactly as its
/// cause and is no evidence about anything else: an error without it says
/// nothing, and a caller must then assume a child may exist.
#[derive(Debug)]
pub struct LaunchRefused {
    pub evidence: LaunchEvidence,
    cause: Error,
}
impl LaunchRefused {
    /// Mark `cause` as a launch failure with `evidence`. Used by the layers
    /// that can prove it; the display text is the cause's.
    pub fn mark(evidence: LaunchEvidence, cause: Error) -> Error {
        Error::Io {
            context: cause.to_string(),
            path: None,
            source: std::io::Error::other(Self { evidence, cause }),
        }
    }

    /// The marker inside an [`Error`], if that is what it is.
    pub fn of(error: &Error) -> Option<&Self> {
        match error {
            Error::Io { source, .. } => source.get_ref()?.downcast_ref::<Self>(),
            _ => None,
        }
    }

    /// The original error, in its original variant.
    pub fn cause(&self) -> &Error {
        &self.cause
    }

    /// `error` as it was before it was marked, or itself when it is not marked.
    pub fn into_cause(error: Error) -> Error {
        match error {
            Error::Io {
                context,
                path,
                source,
            } => {
                match source
                    .get_ref()
                    .is_some_and(|inner| inner.downcast_ref::<Self>().is_some())
                {
                    true => match source.into_inner().map(|inner| inner.downcast::<Self>()) {
                        Some(Ok(marker)) => marker.cause,
                        _ => unreachable!("checked to be a marker"),
                    },
                    false => Error::Io {
                        context,
                        path,
                        source,
                    },
                }
            }
            other => other,
        }
    }
}
impl std::fmt::Display for LaunchRefused {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Display::fmt(&self.cause, f)
    }
}
impl std::error::Error for LaunchRefused {}

/// What is known of one held launch attempt at a moment. It only ever moves
/// forward: `Unpolled`, `Possible`, then `NeverLaunched` or `Launched`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LaunchState {
    /// The launch future was never polled, so no child can exist.
    Unpolled,
    /// The launch was polled and has not answered. A child may exist, and
    /// nothing is proven either way.
    Possible,
    /// No child was created and none can exist: the failure came before the
    /// process was spawned, or the spawn itself failed.
    NeverLaunched,
    /// A child was created. `proof` is its own reaper's evidence as it stands.
    Launched { pid: u32, proof: Completion },
}

/// What a caller may do with a launch attempt, read by [`LaunchRecord::settle_within`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LaunchSettlement {
    /// Positively no child: the launch was never polled or never launched.
    NoLaunch,
    /// The original child's reaper proved its definitive reap.
    Reaped(ExitOutcome),
    /// Nothing is proven. The launch may have created a child, or the child it
    /// created has no definitive proof yet (`Pending`) or its reaper ended
    /// without any (`Lost`). The caller keeps whatever custody it holds and may
    /// ask again; a bound elapsing, silence or absence is never proof.
    Uncertain { pid: Option<u32>, state: Completion },
}

#[derive(Debug, Clone)]
enum LaunchPhase {
    Unpolled,
    Possible,
    NeverLaunched,
    Launched {
        pid: u32,
        proof: watch::Receiver<Completion>,
    },
}

/// The record of one held launch attempt, owned by whoever holds a clone and
/// written by the native launch thread. A launch future that is cancelled or
/// dropped at any await therefore loses nothing: the native thread still
/// resolves the record when it knows whether it created a child, and when the
/// child's own reaper publishes its proof. It is armed (`Possible`) at the
/// first poll of the launch, before any early check, so every later exit
/// defaults to "a launch may have happened".
#[derive(Debug, Clone)]
pub struct LaunchRecord {
    phase: Arc<watch::Sender<LaunchPhase>>,
}
impl Default for LaunchRecord {
    fn default() -> Self {
        Self::new()
    }
}
impl LaunchRecord {
    pub fn new() -> Self {
        Self {
            phase: Arc::new(watch::channel(LaunchPhase::Unpolled).0),
        }
    }

    fn arm(&self) {
        self.phase.send_if_modified(|phase| {
            matches!(phase, LaunchPhase::Unpolled)
                .then(|| *phase = LaunchPhase::Possible)
                .is_some()
        });
    }

    fn never_launched(&self) {
        self.phase.send_if_modified(|phase| {
            matches!(phase, LaunchPhase::Unpolled | LaunchPhase::Possible)
                .then(|| *phase = LaunchPhase::NeverLaunched)
                .is_some()
        });
    }

    fn launched(&self, pid: u32, proof: watch::Receiver<Completion>) {
        self.phase.send_if_modified(|phase| {
            matches!(phase, LaunchPhase::Unpolled | LaunchPhase::Possible)
                .then(|| *phase = LaunchPhase::Launched { pid, proof })
                .is_some()
        });
    }

    /// Whether `other` is a clone of this very record: the same attempt, never
    /// one that merely reads the same.
    pub fn same_attempt(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.phase, &other.phase)
    }

    /// The record as it stands, read without waiting.
    pub fn state(&self) -> LaunchState {
        match &*self.phase.borrow() {
            LaunchPhase::Unpolled => LaunchState::Unpolled,
            LaunchPhase::Possible => LaunchState::Possible,
            LaunchPhase::NeverLaunched => LaunchState::NeverLaunched,
            LaunchPhase::Launched { pid, proof } => LaunchState::Launched {
                pid: *pid,
                proof: proof_state(proof),
            },
        }
    }

    /// Wait for at most `bound` for a decisive answer. It sends no signal and
    /// never infers anything: the answer is the native thread's own record and
    /// the child's own reaper's proof. Dropping the future changes nothing, and
    /// asking again is how an uncertain attempt is retried. Call it once the
    /// launch future is gone; while that future is unpolled and alive the
    /// answer is only a snapshot.
    pub async fn settle_within(&self, bound: Duration) -> LaunchSettlement {
        let deadline = tokio::time::Instant::now() + bound;
        let mut phase = self.phase.subscribe();
        loop {
            let current = phase.borrow_and_update().clone();
            match current {
                LaunchPhase::Unpolled | LaunchPhase::NeverLaunched => {
                    return LaunchSettlement::NoLaunch;
                }
                LaunchPhase::Possible => {
                    // The sender lives in this record, so a change is the only
                    // way out besides the bound.
                    if !matches!(
                        tokio::time::timeout_at(deadline, phase.changed()).await,
                        Ok(Ok(()))
                    ) {
                        return self.settlement();
                    }
                }
                LaunchPhase::Launched { pid, proof } => {
                    let state = match tokio::time::timeout_at(deadline, proof_wait(&proof)).await {
                        Ok(state) => state,
                        Err(_) => proof_state(&proof),
                    };
                    return match state {
                        Completion::Reaped(outcome) => LaunchSettlement::Reaped(outcome),
                        state => LaunchSettlement::Uncertain {
                            pid: Some(pid),
                            state,
                        },
                    };
                }
            }
        }
    }

    /// Read the evidence without waiting, after the launch future has ended.
    pub fn settlement(&self) -> LaunchSettlement {
        match self.state() {
            LaunchState::Unpolled | LaunchState::NeverLaunched => LaunchSettlement::NoLaunch,
            LaunchState::Possible => LaunchSettlement::Uncertain {
                pid: None,
                state: Completion::Pending,
            },
            LaunchState::Launched {
                proof: Completion::Reaped(outcome),
                ..
            } => LaunchSettlement::Reaped(outcome),
            LaunchState::Launched { pid, proof } => LaunchSettlement::Uncertain {
                pid: Some(pid),
                state: proof,
            },
        }
    }
}

/// Deterministic faults for the native reaper, for tests and cross-crate
/// fixtures only. Each is armed from outside and consumed by the next reap.
#[cfg(any(test, feature = "test-support"))]
#[derive(Default)]
pub struct ReapFaults {
    fail_wait: AtomicBool,
    wait_failed: AtomicBool,
    resume: AtomicBool,
    drop_advisory: AtomicBool,
    drop_advisory_early: AtomicBool,
    /// The held children whose advisory notifier the reaper dropped before the
    /// proof barrier, by exact identity, in order.
    advisory_lost_early: Mutex<Vec<ProcessIdentity>>,
    lose_proof: AtomicBool,
    lose_reply: AtomicBool,
    refuse_setup: AtomicBool,
    /// Launches waiting at their work admission, before any native thread.
    work_waiters: std::sync::atomic::AtomicUsize,
    /// Native launch threads that have started.
    threads: std::sync::atomic::AtomicUsize,
    latch: Mutex<Option<Arc<LatchState>>>,
    signals: std::sync::atomic::AtomicUsize,
    settle_arm: std::sync::atomic::AtomicU8,
    settle_reached: std::sync::atomic::AtomicU8,
    proofs: Mutex<Vec<OriginalCompletion>>,
    bootstrap_input: Mutex<Option<oneshot::Sender<File>>>,
    lost: std::sync::atomic::AtomicUsize,
    /// Every release frame a held owner attempted to write, by exact identity.
    frames: Mutex<Vec<ProcessIdentity>>,
}
/// The points inside the reaper where a fixture can stop it and look. While
/// the child is live, supervised and not yet stopped; and in its final
/// publication: admission already returned and nothing published yet, then the
/// definitive proof published and the advisory outcome not yet.
#[cfg(any(test, feature = "test-support"))]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SettleStage {
    BeforeProof = 1,
    AfterProof = 2,
    /// The supervising loop, with the original child live. Nothing is sent to
    /// the child, and nothing it is asked is acted on, until the barrier is
    /// released.
    WhileLive = 3,
    /// The launch thread, the instant after the child was created and before
    /// any exchange with it or any answer to the launch future. Nothing is
    /// sent to the child until the barrier is released.
    AfterSpawn = 4,
    /// The launch thread, as soon as it exists and before it has done anything
    /// that could create a child. Nothing has been spawned until the barrier
    /// is released.
    BeforeSpawn = 5,
}
#[cfg(any(test, feature = "test-support"))]
impl ReapFaults {
    /// Make the next reap observation inconclusive: the reaper publishes the
    /// advisory empty outcome, holds at the barrier and retries `wait`.
    pub fn inject_inconclusive_wait(&self) {
        self.fail_wait.store(true, Ordering::SeqCst);
    }
    /// Whether that inconclusive observation has happened and the reaper is at
    /// (or past) the barrier.
    pub fn inconclusive_wait_seen(&self) -> bool {
        self.wait_failed.load(Ordering::SeqCst)
    }
    /// Make the next definitive reap end its reaper without publishing the
    /// proof, as a reaper that died would: the child is reaped and the advisory
    /// outcome is published, but the evidence reads [`Completion::Lost`].
    pub fn lose_proof(&self) {
        self.lose_proof.store(true, Ordering::SeqCst);
    }
    /// Make the next launch lose its answer after the child exists and is held:
    /// the native thread drops the held child (which cancels it, so its own
    /// reaper still stops and proves it) and never answers the launch future,
    /// which then fails with no evidence at all.
    pub fn lose_reply(&self) {
        self.lose_reply.store(true, Ordering::SeqCst);
    }
    /// Make the next launch refuse its own setup after its child exists: the
    /// native thread has spawned the child, and answers with a workspace refusal
    /// of the same form as the real setup check before any usable owner or
    /// identity exists. It then stops the child and reaps it as it does for any
    /// post-spawn setup failure. One shot.
    pub fn refuse_setup_once(&self) {
        self.refuse_setup.store(true, Ordering::SeqCst);
    }
    /// How many launches are queued at their work admission: polled, armed
    /// `Possible`, and with no native thread yet. A saturated work set
    /// ([`LinuxHeldProcessManager::saturate_work`]) holds them there.
    pub fn launches_awaiting_work(&self) -> usize {
        self.work_waiters.load(Ordering::SeqCst)
    }
    /// How many native launch threads have started. A launch that never got
    /// past its work admission, or its deadline, adds none.
    pub fn launch_threads_started(&self) -> usize {
        self.threads.load(Ordering::SeqCst)
    }
    /// Arm the publication latch of the next launch to be polled. That launch's
    /// reaper stops after its admission is returned and before it publishes its
    /// definitive proof, whatever the path (a setup refusal or a supervised
    /// child), until [`PublicationLatch::release`]. It is independent of
    /// [`Self::resume_reap`], so a fixture's own teardown cannot let it go. One
    /// shot: arm it only once the launches before it have finished.
    pub fn arm_publication_latch(&self) -> PublicationLatch {
        self.arm_publication_latch_for(LATCH_WATCHDOG)
    }
    /// [`Self::arm_publication_latch`] with the watchdog this long, to witness
    /// that its expiry publishes nothing.
    pub fn arm_publication_latch_for(&self, watchdog: Duration) -> PublicationLatch {
        let state = Arc::new(LatchState {
            arrived: AtomicBool::new(false),
            released: AtomicBool::new(false),
            expired: AtomicBool::new(false),
            watchdog,
        });
        *self.latch.lock().unwrap_or_else(|e| e.into_inner()) = Some(state.clone());
        PublicationLatch(state)
    }
    /// Release every barrier of this manager, the inconclusive wait and the
    /// settle stage alike. The reaper also leaves each by itself after a bound.
    pub fn resume_reap(&self) {
        self.resume.store(true, Ordering::SeqCst);
    }
    /// Stop the reaper's final publication at `stage` the next time it gets
    /// there, until [`Self::resume_reap`].
    pub fn pause_settle(&self, stage: SettleStage) {
        self.settle_arm.store(stage as u8, Ordering::SeqCst);
    }
    /// Duplicate the next held helper's input for a liveness witness. Holding
    /// the duplicate across abort prevents EOF from ending the helper while
    /// its reaper is paused. The fixture must never write to this descriptor.
    pub fn keep_next_bootstrap_open(&self) -> oneshot::Receiver<File> {
        let (send, receive) = oneshot::channel();
        assert!(
            self.bootstrap_input
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .replace(send)
                .is_none()
        );
        receive
    }
    /// The stage the reaper is stopped at, if it got there.
    pub fn settle_paused_at(&self) -> Option<SettleStage> {
        match self.settle_reached.load(Ordering::SeqCst) {
            1 => Some(SettleStage::BeforeProof),
            2 => Some(SettleStage::AfterProof),
            3 => Some(SettleStage::WhileLive),
            4 => Some(SettleStage::AfterSpawn),
            5 => Some(SettleStage::BeforeSpawn),
            _ => None,
        }
    }
    /// Every child this manager handed out whose definitive proof is not
    /// published, by identity. Empty means each one was affirmatively reaped:
    /// a fixture that is about to remove its scratch root asks this, rather
    /// than infer the reap from idle admission or an absent number. The one
    /// exception is a proof the fixture itself made the reaper lose
    /// ([`Self::lose_proof`]): that child counts once its exact identity,
    /// number and start time, is gone from the kernel.
    pub fn unproved(&self) -> Vec<ProcessIdentity> {
        self.proofs
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .iter()
            .filter(|proof| match proof.state() {
                Completion::Reaped(_) => false,
                Completion::Lost if self.lost.load(Ordering::SeqCst) > 0 => {
                    let identity = proof.identity();
                    kernel_start(identity.pid)
                        .map(|start| start.as_ref() == Some(&identity.start))
                        .unwrap_or(true)
                }
                _ => true,
            })
            .map(|proof| proof.identity().clone())
            .collect()
    }
    fn record(&self, proof: OriginalCompletion) {
        self.proofs
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push(proof);
    }
    /// The identities of the held children whose release frame this manager's
    /// owners attempted to write, in order. The record is made immediately
    /// before the write, so a write that fails or is partial still counts, and
    /// a release refused before the frame block never appears. It observes the
    /// frame boundary only: the child's own command, and so any marker it
    /// writes, comes later and is not evidence of the frame.
    pub fn release_frames(&self) -> Vec<ProcessIdentity> {
        self.frames
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }
    /// How many numeric signals the reapers of this manager have sent. A reap
    /// that stays unresolved must not raise it.
    pub fn signals_sent(&self) -> usize {
        self.signals.load(Ordering::SeqCst)
    }
    fn pause(&self, stage: SettleStage) {
        if self.settle_arm.load(Ordering::SeqCst) != stage as u8 {
            return;
        }
        self.settle_arm.store(0, Ordering::SeqCst);
        self.settle_reached.store(stage as u8, Ordering::SeqCst);
        let end = Instant::now() + FAULT_WATCHDOG;
        while !self.resume.load(Ordering::SeqCst) && Instant::now() < end {
            std::thread::sleep(TICK);
        }
    }
    /// Drop the advisory notifier without publishing at the next definitive
    /// reap, after the definitive evidence is published.
    pub fn drop_advisory_notifier(&self) {
        self.drop_advisory.store(true, Ordering::SeqCst);
    }
    /// Injected early loss: drop the advisory notifier without publishing at
    /// the next definitive reap of an owned held child, as soon as the child is
    /// reaped and before [`SettleStage::BeforeProof`], so the advisory reads
    /// lost while the definitive proof is still unpublished. The native order
    /// never does this: it drops the notifier only after the proof (see
    /// [`Self::drop_advisory_notifier`]). Pair it with
    /// [`Self::pause_settle`] at `BeforeProof` to hold the proof under the
    /// fixture's control. One shot, off unless armed.
    pub fn drop_advisory_notifier_before_proof(&self) {
        self.drop_advisory_early.store(true, Ordering::SeqCst);
    }
    /// The held children, by exact identity and in order, whose advisory
    /// notifier [`Self::drop_advisory_notifier_before_proof`] dropped. It is
    /// recorded after the drop and before the proof barrier, so a fixture that
    /// sees the identity here knows that child's advisory is already lost.
    pub fn advisory_dropped_before_proof(&self) -> Vec<ProcessIdentity> {
        self.advisory_lost_early
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }
}
/// Bound on the injected barrier, so a fixture that never resumes cannot
/// strand the reaper thread.
#[cfg(any(test, feature = "test-support"))]
const FAULT_WATCHDOG: Duration = Duration::from_secs(30);
/// Bound on the publication latch. It is longer than any fixture's teardown, so
/// an expiry is the failure of a harness that never released it.
#[cfg(any(test, feature = "test-support"))]
const LATCH_WATCHDOG: Duration = Duration::from_secs(120);

#[cfg(any(test, feature = "test-support"))]
struct LatchState {
    arrived: AtomicBool,
    released: AtomicBool,
    expired: AtomicBool,
    watchdog: Duration,
}

/// The test-owned half of a one-shot publication latch
/// ([`ReapFaults::arm_publication_latch`]). The reaper half is moved into the
/// launch thread, so releasing is the harness's alone.
#[cfg(any(test, feature = "test-support"))]
#[derive(Clone)]
pub struct PublicationLatch(Arc<LatchState>);
#[cfg(any(test, feature = "test-support"))]
impl PublicationLatch {
    /// Whether the reaper is parked at its publication point: its child is
    /// reaped and its admission returned, and nothing is published.
    pub fn arrived(&self) -> bool {
        self.0.arrived.load(Ordering::SeqCst)
    }
    /// Let the reaper publish.
    pub fn release(&self) {
        self.0.released.store(true, Ordering::SeqCst);
    }
    /// Whether the watchdog gave up before a release. The reaper then ends
    /// without publishing, so the proof reads [`Completion::Lost`]: a late
    /// publication can never stand in for the release.
    pub fn expired(&self) -> bool {
        self.0.expired.load(Ordering::SeqCst)
    }
    /// A guard that releases the latch when it drops, so a failing harness
    /// cannot strand the reaper.
    #[must_use]
    pub fn release_on_drop(&self) -> ReleaseLatchOnDrop {
        ReleaseLatchOnDrop(self.clone())
    }
}
#[cfg(any(test, feature = "test-support"))]
pub struct ReleaseLatchOnDrop(PublicationLatch);
#[cfg(any(test, feature = "test-support"))]
impl Drop for ReleaseLatchOnDrop {
    fn drop(&mut self) {
        self.0.release();
    }
}
#[cfg(any(test, feature = "test-support"))]
impl LatchState {
    /// Park until released. `false` when the watchdog expired first.
    fn park(&self) -> bool {
        self.arrived.store(true, Ordering::SeqCst);
        let end = Instant::now() + self.watchdog;
        while !self.released.load(Ordering::SeqCst) {
            if Instant::now() >= end {
                self.expired.store(true, Ordering::SeqCst);
                return false;
            }
            std::thread::sleep(TICK);
        }
        true
    }
}

#[cfg(test)]
#[derive(Default)]
struct Hooks {
    delay: Duration,
    pid: std::sync::atomic::AtomicU32,
    launches: std::sync::atomic::AtomicUsize,
    reaped: Mutex<Option<ExitOutcome>>,
    duplicate: Mutex<Option<File>>,
    keep_duplicate: bool,
    wrong_cwd: bool,
    pause_supervision: AtomicBool,
}

struct Control {
    transition: Mutex<()>,
    stop: Mutex<Option<Duration>>,
    signal: Mutex<Option<Signal>>,
    signal_closed: AtomicBool,
    aborted: AtomicBool,
    released: AtomicBool,
    // The wait has returned, so there is no child to retain for cleanup.
    // Identified stops keep reading the registry until proof publication.
    reaped: AtomicBool,
    exit: ExitSignal,
    completion: watch::Receiver<Completion>,
    identity: Mutex<Option<ProcessIdentity>>,
    reap_return: Duration,
    /// The manager's ordered-shutdown cutoff, once one has begun.
    shutdown: Arc<OnceLock<Instant>>,
    signalled_by_shutdown: Arc<AtomicBool>,
    /// Set when a caller was returned [`ReapUnresolved`]. It is never cleared:
    /// the registry entry goes when the reaper has its proof.
    unresolved: AtomicBool,
}
impl Control {
    fn original_completion(&self, identity: &ProcessIdentity) -> OriginalCompletion {
        OriginalCompletion {
            identity: identity.clone(),
            rx: self.completion.clone(),
            signalled_by_shutdown: self.signalled_by_shutdown.clone(),
        }
    }

    fn request_signal(&self, signal: Signal) -> bool {
        let _transition = self.transition.lock().unwrap_or_else(|e| e.into_inner());
        if self.signal_closed.load(Ordering::SeqCst) || self.exit.try_get().is_some() {
            return false;
        }
        if !self.released.load(Ordering::SeqCst) {
            self.aborted.store(true, Ordering::SeqCst);
            return true;
        }
        let mut pending = self.signal.lock().unwrap_or_else(|e| e.into_inner());
        if pending.is_some()
            && (matches!(*pending, Some(Signal::Kill))
                || !matches!(signal, Signal::Kill | Signal::Term))
        {
            return false;
        }
        *pending = Some(signal);
        true
    }
    fn request_stop(&self, grace: Duration) {
        let _transition = self.transition.lock().unwrap_or_else(|e| e.into_inner());
        if self.signal_closed.load(Ordering::SeqCst) || self.exit.try_get().is_some() {
            return;
        }
        if !self.released.load(Ordering::SeqCst) {
            self.aborted.store(true, Ordering::SeqCst);
        } else {
            *self.stop.lock().unwrap_or_else(|e| e.into_inner()) = Some(grace);
        }
    }
    fn cancel(&self) {
        let _transition = self.transition.lock().unwrap_or_else(|e| e.into_inner());
        self.aborted.store(true, Ordering::SeqCst);
    }
    /// Whether a seal, an abort or a shutdown ends an unreleased child. For a
    /// released one a shutdown's grace overrides this: see the reaper's loop.
    fn check(&self, work: &SpawnWork) -> Result<()> {
        if self.aborted.load(Ordering::SeqCst)
            || work.is_sealed()
            || (self.shutdown.get().is_some() && !self.released.load(Ordering::SeqCst))
        {
            Err(Error::other("held launch cancelled"))
        } else {
            Ok(())
        }
    }
}
struct CancelOnDrop(Option<Arc<Control>>);
impl Drop for CancelOnDrop {
    fn drop(&mut self) {
        if let Some(control) = &self.0 {
            control.cancel();
        }
    }
}

#[async_trait]
impl HeldProcessManager for LinuxHeldProcessManager {
    async fn spawn_held(
        &self,
        admission: Box<dyn SpawnReservation>,
        request: HeldSpawn<'_>,
    ) -> Result<HeldChild> {
        self.spawn_held_evidenced(admission, request)
            .await
            .map_err(|failure| failure.error)
    }

    fn observe(&self, pid: u32) -> Result<Option<ProcessStart>> {
        kernel_start(pid)
    }

    async fn stop_identified(
        &self,
        identity: &ProcessIdentity,
        grace: Duration,
    ) -> Result<IdentifiedStop> {
        self.stop_identified_inner(identity, grace).await
    }
}

impl LinuxHeldProcessManager {
    /// [`HeldProcessManager::spawn_held`], with what a failure proves about
    /// the child it may have created ([`LaunchFailure`]). Success, cancellation
    /// and every other behaviour are the port's.
    pub async fn spawn_held_evidenced(
        &self,
        admission: Box<dyn SpawnReservation>,
        request: HeldSpawn<'_>,
    ) -> std::result::Result<HeldChild, LaunchFailure> {
        self.spawn_held_recorded(admission, request, &LaunchRecord::new())
            .await
    }

    /// [`Self::spawn_held_evidenced`] that also keeps `record`, which the
    /// caller holds outside this future. The record is armed at the first poll
    /// and resolved by the native launch thread, so what the launch learned
    /// survives this future being cancelled or dropped at any await.
    pub async fn spawn_held_recorded(
        &self,
        mut admission: Box<dyn SpawnReservation>,
        request: HeldSpawn<'_>,
        record: &LaunchRecord,
    ) -> std::result::Result<HeldChild, LaunchFailure> {
        record.arm();
        // Until the launch thread is authorised nothing can have created a
        // child, so a future that is dropped or refused here is positive
        // evidence of no launch. The guard is the only thing that says so, and
        // it is disarmed immediately before the thread exists.
        let mut prethread = Prethread(Some(record.clone()));
        // One absolute deadline from the first poll bounds the work admission
        // and the reply alike.
        let deadline = tokio::time::Instant::now() + self.launch_bound();
        #[cfg(any(test, feature = "test-support"))]
        let latch = self
            .faults
            .latch
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take();
        // Everything before the launch thread exists cannot have created a
        // child: no process is spawned until that thread runs its setup.
        let early: Result<_> = async {
            let mut token = [0; 16];
            File::open("/dev/urandom")
                .map_err(io_error)?
                .read_exact(&mut token)
                .map_err(io_error)?;
            let (payload, envc) = encode(&request, self.environment.as_ref(), token)?;
            let argc = request.args.len();
            if !admission.try_admit() || self.work.is_sealed() {
                return Err(Error::other("held launch admission closed"));
            }
            let slot = self
                .slots
                .clone()
                .try_acquire_owned()
                .map_err(|_| Error::other("held launch capacity exhausted"))?;
            let owned_work = {
                #[cfg(any(test, feature = "test-support"))]
                let _queued = Queued::new(&self.faults);
                tokio::time::timeout_at(deadline, self.work.enter())
                    .await
                    .map_err(|_| Error::other("held launch admission deadline elapsed"))?
                    .ok_or_else(|| Error::other("held launch admission closed"))?
            };
            let directory = match request.entry {
                HeldEntry::Directory(directory) => directory
                    .checked_file()?
                    .try_clone()
                    .map_err(workspace_error)?,
                HeldEntry::SharedRoot(root) => File::open(root).map_err(workspace_error)?,
            };
            if !directory.metadata().map_err(workspace_error)?.is_dir() {
                return Err(workspace_error("held entry is not a directory"));
            }
            let expected = directory.metadata().map_err(workspace_error)?;
            let expected = (expected.dev(), expected.ino());
            // The synchronous preparation above is outside the timer's reach:
            // look at the clock again before a thread is started.
            if tokio::time::Instant::now() >= deadline {
                return Err(Error::other("held launch admission deadline elapsed"));
            }
            Ok((
                token, payload, envc, argc, slot, owned_work, directory, expected,
            ))
        }
        .await;
        let (token, payload, envc, argc, slot, owned_work, directory, expected) =
            early.map_err(LaunchFailure::never)?;
        let image = self.image.clone();
        let work = self.work.clone();
        let children = self.children.clone();
        let (notify, exit) = ExitSignal::channel();
        let (proof, completion) = watch::channel(Completion::Pending);
        let control = Arc::new(Control {
            transition: Mutex::new(()),
            stop: Mutex::new(None),
            signal: Mutex::new(None),
            signal_closed: AtomicBool::new(false),
            aborted: AtomicBool::new(false),
            released: AtomicBool::new(false),
            reaped: AtomicBool::new(false),
            exit,
            completion,
            identity: Mutex::new(None),
            reap_return: self.reap_return,
            shutdown: self.shutdown.clone(),
            signalled_by_shutdown: Arc::default(),
            unresolved: AtomicBool::new(false),
        });
        let mut cancel = CancelOnDrop(Some(control.clone()));
        let (send, receive) = oneshot::channel::<LaunchReply>();
        let handle = tokio::runtime::Handle::current();
        let thread_control = control.clone();
        let thread_record = record.clone();
        #[cfg(test)]
        let hooks = self.hooks.clone();
        #[cfg(any(test, feature = "test-support"))]
        let faults = self.faults.clone();
        // From here the native thread owns the right to say what the launch
        // created. There is no await between this and the thread's creation, so
        // the future cannot be dropped in between.
        prethread.0.take();
        // Library-first exemption: the frozen installed-image exchange and its
        // ownership phases are specific to this port; std owns spawn and wait.
        std::thread::Builder::new()
            .name("held-launch".into())
            .spawn(move || {
                let _context = handle.enter();
                #[cfg(any(test, feature = "test-support"))]
                faults.threads.fetch_add(1, Ordering::SeqCst);
                let mut resources = Resources {
                    slot: Some(slot),
                    lease: Some(owned_work),
                };
                #[cfg(any(test, feature = "test-support"))]
                faults.pause(SettleStage::BeforeSpawn);
                let setup = (|| -> Result<(Child, Instant)> {
                    thread_control.check(&work)?;
                    let _scope = admission.enter();
                    resources.lease = Some(
                        super::gate::take_admitted_work(&work)
                            .or_else(|| work.track())
                            .ok_or_else(|| Error::other("held admission closed"))?,
                    );
                    thread_control.check(&work)?;
                    let child = super::gate::with_spawn_gate(|| {
                        Command::new(format!("/proc/self/fd/{}", image.as_raw_fd()))
                            .arg0("orch-held-bootstrap")
                            .arg("--orch-held-bootstrap-v1")
                            .env_clear()
                            .current_dir(format!("/proc/self/fd/{}", directory.as_raw_fd()))
                            .stdin(Stdio::piped())
                            .stdout(Stdio::piped())
                            .stderr(Stdio::piped())
                            .process_group(0)
                            .spawn()
                    })
                    .map_err(io_error)?;
                    Ok((child, Instant::now()))
                })();
                drop(directory);
                drop(image);
                let (mut child, spawned) = match setup {
                    Ok(child) => child,
                    Err(error) => {
                        // No process was spawned: every step of the setup
                        // that can fail comes before, or is, the spawn.
                        drop(resources);
                        thread_record.never_launched();
                        let _ = send.send(LaunchReply::NeverLaunched(error));
                        return;
                    }
                };
                let pid = child.id();
                // E723 P3: the work child exists at the actual child result,
                // before the bootstrap exchange and any launch marker. Count
                // it for the armed invented workspace, if any.
                #[cfg(any(test, feature = "test-support"))]
                if let Some(observation) = take_held_work_child_hook(expected) {
                    observation.record_child();
                }
                // The child exists. The record says so before any exchange with
                // it, so a launch future that is gone still learns where the
                // child's own proof will appear.
                thread_record.launched(pid, thread_control.completion.clone());
                #[cfg(any(test, feature = "test-support"))]
                faults.pause(SettleStage::AfterSpawn);
                #[cfg(test)]
                {
                    if hooks.keep_duplicate {
                        *hooks.duplicate.lock().unwrap() = Some(File::from(
                            child
                                .stdin
                                .as_ref()
                                .unwrap()
                                .as_fd()
                                .try_clone_to_owned()
                                .unwrap(),
                        ));
                    }
                    hooks.pid.store(pid, Ordering::SeqCst);
                    if !hooks.delay.is_zero() {
                        let ready = Instant::now() + Duration::from_secs(5);
                        while thread_control.check(&work).is_ok() && Instant::now() < ready {
                            let tasks = std::fs::read_dir(format!("/proc/{pid}/task"))
                                .map(|tasks| tasks.count())
                                .unwrap_or(0);
                            let ended = std::fs::read_to_string(format!("/proc/{pid}/stat"))
                                .is_ok_and(|stat| {
                                    stat.rsplit_once(") ")
                                        .is_some_and(|(_, tail)| tail.starts_with("Z "))
                                });
                            if tasks >= 2 || ended {
                                break;
                            }
                            std::thread::sleep(TICK);
                        }
                    }
                    let end = Instant::now() + hooks.delay;
                    while Instant::now() < end && thread_control.check(&work).is_ok() {
                        std::thread::sleep(TICK);
                    }
                }
                #[cfg(test)]
                let expected = if hooks.wrong_cwd {
                    (expected.0 ^ 1, expected.1)
                } else {
                    expected
                };
                #[cfg(any(test, feature = "test-support"))]
                let refused = faults.refuse_setup.swap(false, Ordering::SeqCst);
                #[cfg(not(any(test, feature = "test-support")))]
                let refused = false;
                let prepared = if refused {
                    Err(workspace_error("injected setup refusal"))
                } else {
                    prepare(
                        &mut child,
                        Launch {
                            token,
                            payload,
                            argc,
                            envc,
                            expected,
                            ready_deadline: spawned + DEADLINE,
                        },
                        &thread_control,
                        &work,
                        #[cfg(test)]
                        &hooks,
                    )
                };
                let identity = match prepared {
                    Ok(owner) => {
                        let identity = owner.identity.clone();
                        #[cfg(any(test, feature = "test-support"))]
                        let mut owner = owner;
                        #[cfg(any(test, feature = "test-support"))]
                        {
                            owner.faults = Some(faults.clone());
                            if let Some(send) = faults
                                .bootstrap_input
                                .lock()
                                .unwrap_or_else(|e| e.into_inner())
                                .take()
                                && let Some(input) = &owner.input
                                && let Ok(input) = input.as_fd().try_clone_to_owned()
                            {
                                let _ = send.send(File::from(input));
                            }
                            faults.record(thread_control.original_completion(&owner.identity));
                        }
                        children
                            .lock()
                            .unwrap_or_else(|e| e.into_inner())
                            .insert(identity.clone(), Arc::downgrade(&thread_control));
                        #[cfg(any(test, feature = "test-support"))]
                        if faults.lose_reply.swap(false, Ordering::SeqCst) {
                            // The held child goes with its cancellation; the
                            // launch future is never answered.
                            drop(owner);
                            drop(send);
                        } else {
                            let _ = send.send(LaunchReply::Held(HeldChild::new(Box::new(owner))));
                        }
                        #[cfg(not(any(test, feature = "test-support")))]
                        let _ = send.send(LaunchReply::Held(HeldChild::new(Box::new(owner))));
                        identity
                    }
                    Err(error) => {
                        // Refuse any further stop or signal, then answer at
                        // once: the caller's reply never depends on this
                        // thread's reap. The send is nonblocking and its loss
                        // changes nothing below, so the child is killed and
                        // waited for exactly as before, and the same Child,
                        // permit and work lease are held until that wait
                        // returns.
                        thread_control.signal_closed.store(true, Ordering::SeqCst);
                        let _ = send.send(LaunchReply::SetupRefused(error));
                        kill_owned(
                            &mut child,
                            #[cfg(any(test, feature = "test-support"))]
                            &faults,
                        );
                        let status = definitive_wait(
                            &mut child,
                            None,
                            &notify,
                            #[cfg(any(test, feature = "test-support"))]
                            &faults,
                        );
                        // Idle observers can read the test record as soon as admission returns.
                        #[cfg(test)]
                        {
                            *hooks.reaped.lock().unwrap() = Some(outcome(status));
                        }
                        drop(resources);
                        settle(
                            &proof,
                            notify,
                            status,
                            #[cfg(any(test, feature = "test-support"))]
                            &faults,
                            #[cfg(any(test, feature = "test-support"))]
                            latch.as_deref(),
                            #[cfg(any(test, feature = "test-support"))]
                            None,
                        );
                        return;
                    }
                };
                // Both calls hold the transition lock while checking and
                // closing signal admission on the original child's exit.
                let observe_exit = |child: &mut Child| {
                    let result = child.try_wait();
                    if !matches!(result, Ok(None)) {
                        thread_control.signal_closed.store(true, Ordering::SeqCst);
                        thread_control
                            .signal
                            .lock()
                            .unwrap_or_else(|e| e.into_inner())
                            .take();
                    }
                    result
                };
                let mut term_deadline = None;
                let mut shutdown_term_sent = false;
                let status = loop {
                    #[cfg(any(test, feature = "test-support"))]
                    faults.pause(SettleStage::WhileLive);
                    #[cfg(test)]
                    while hooks.pause_supervision.load(Ordering::SeqCst)
                        && thread_control.check(&work).is_ok()
                    {
                        std::thread::sleep(TICK);
                    }
                    if let Some(signal) = thread_control
                        .signal
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .take()
                    {
                        signal_child(
                            &child,
                            signal,
                            #[cfg(any(test, feature = "test-support"))]
                            &faults,
                        );
                    }
                    if let Some(grace) = thread_control
                        .stop
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .take()
                    {
                        signal_child(
                            &child,
                            Signal::Term,
                            #[cfg(any(test, feature = "test-support"))]
                            &faults,
                        );
                        let end = Instant::now() + grace;
                        term_deadline =
                            Some(term_deadline.map_or(end, |old: Instant| old.min(end)));
                    }
                    let stop_expired = term_deadline.is_some_and(|end| Instant::now() >= end);
                    if stop_expired {
                        thread_control.cancel();
                    }
                    // Decided under the transition lock, so a release is wholly
                    // before this (the child gets the grace) or is refused.
                    let (kill, shutdown_kill) = {
                        let _transition = thread_control
                            .transition
                            .lock()
                            .unwrap_or_else(|e| e.into_inner());
                        // The triggers are read before the cutoff. A shutdown
                        // arms its grace before it seals or aborts, so whoever
                        // sees either of those sees the grace too.
                        let cancelled = thread_control.check(&work).is_err();
                        let (kill, shutdown_kill) = match thread_control.shutdown.get() {
                            Some(&cutoff) if thread_control.released.load(Ordering::SeqCst) => {
                                let cutoff_reached = Instant::now() >= cutoff;
                                let shutdown_kill = cutoff_reached && !stop_expired;
                                // An already ended child keeps its independent
                                // outcome. Check just before this stop signals.
                                if !shutdown_term_sent || shutdown_kill {
                                    match observe_exit(&mut child) {
                                        Ok(None) => {}
                                        Ok(Some(status)) => break Ok(status),
                                        Err(error) => break Err(error),
                                    }
                                }
                                if !shutdown_term_sent {
                                    shutdown_term_sent = true;
                                    let sent = signal_child(
                                        &child,
                                        Signal::Term,
                                        #[cfg(any(test, feature = "test-support"))]
                                        &faults,
                                    );
                                    thread_control
                                        .signalled_by_shutdown
                                        .store(sent, Ordering::Release);
                                }
                                let cutoff_reached = Instant::now() >= cutoff;
                                (
                                    stop_expired || cutoff_reached,
                                    cutoff_reached && !stop_expired,
                                )
                            }
                            _ => (cancelled, false),
                        };
                        if kill {
                            thread_control.signal_closed.store(true, Ordering::SeqCst);
                        }
                        (kill, shutdown_kill)
                    };
                    if kill {
                        let sent = kill_owned(
                            &mut child,
                            #[cfg(any(test, feature = "test-support"))]
                            &faults,
                        );
                        if shutdown_kill && sent {
                            thread_control
                                .signalled_by_shutdown
                                .store(true, Ordering::Release);
                        }
                        break child.wait();
                    }
                    let waited = {
                        let _transition = thread_control
                            .transition
                            .lock()
                            .unwrap_or_else(|e| e.into_inner());
                        observe_exit(&mut child)
                    };
                    match waited {
                        Ok(Some(status)) => break Ok(status),
                        Ok(None) => std::thread::sleep(TICK),
                        Err(error) => break Err(error),
                    }
                };
                let status = definitive_wait(
                    &mut child,
                    Some(status),
                    &notify,
                    #[cfg(any(test, feature = "test-support"))]
                    &faults,
                );
                thread_control.reaped.store(true, Ordering::SeqCst);
                // Idle observers can read the test record as soon as admission returns.
                #[cfg(test)]
                {
                    *hooks.reaped.lock().unwrap() = Some(outcome(status));
                }
                drop(resources);
                {
                    settle(
                        &proof,
                        notify,
                        status,
                        #[cfg(any(test, feature = "test-support"))]
                        &faults,
                        #[cfg(any(test, feature = "test-support"))]
                        latch.as_deref(),
                        #[cfg(any(test, feature = "test-support"))]
                        thread_control
                            .identity
                            .lock()
                            .unwrap_or_else(|e| e.into_inner())
                            .clone(),
                    );
                }
                // Keep the exact owner visible through proof publication.
                // An identified stop arriving here must await that proof.
                let mut registry = children.lock().unwrap_or_else(|e| e.into_inner());
                if registry
                    .get(&identity)
                    .and_then(Weak::upgrade)
                    .is_some_and(|owner| Arc::ptr_eq(&owner, &thread_control))
                {
                    registry.remove(&identity);
                }
            })
            .map_err(|error| {
                record.never_launched();
                LaunchFailure::never(io_error(error))
            })?;
        // The thread exists and may have spawned: a result that never comes
        // proves nothing. The wait is bounded by the same absolute deadline as
        // the admission, and a reply that is ready at the boundary wins.
        let reply = match tokio::time::timeout_at(deadline, receive).await {
            Ok(Ok(reply)) => reply,
            Ok(Err(_)) => {
                return Err(LaunchFailure::unknown(Error::other("held worker exited")));
            }
            Err(_) => {
                // The receiver is dropped with this return, so a reply that
                // arrives later is dropped by the thread that sends it, and a
                // held child in it is cancelled by its own drop. Only the
                // record may say more than "a launch may have happened".
                let error = Error::other("held launch reply deadline elapsed");
                return Err(match record.settlement() {
                    LaunchSettlement::NoLaunch => LaunchFailure::never(error),
                    LaunchSettlement::Reaped(_) => LaunchFailure::reaped(error),
                    LaunchSettlement::Uncertain { .. } => LaunchFailure::unknown(error),
                });
            }
        };
        match reply {
            LaunchReply::Held(held) => {
                cancel.0.take(); // ownership moves to HeldOwner
                Ok(held)
            }
            LaunchReply::NeverLaunched(error) => Err(LaunchFailure::never(error)),
            LaunchReply::SetupRefused(error) => {
                // The refusal is real and is what the caller gets. Whether the
                // child it refused is also reaped is the record's evidence: a
                // reap that is already proven, or that proves within the lesser
                // of the return bound and what is left of the deadline,
                // marks it. Pending or lost leaves it unmarked, and the record
                // is the caller's to ask again. Nothing is read from a number,
                // and nothing is signalled here.
                let bound = self
                    .reap_return
                    .min(deadline.saturating_duration_since(tokio::time::Instant::now()));
                Err(match record.settle_within(bound).await {
                    LaunchSettlement::Reaped(_) => LaunchFailure::reaped(error),
                    _ => LaunchFailure::unknown(error),
                })
            }
        }
    }

    async fn stop_identified_inner(
        &self,
        identity: &ProcessIdentity,
        grace: Duration,
    ) -> Result<IdentifiedStop> {
        let Some(control) = self.registered(identity) else {
            return match self.observe(identity.pid)? {
                None => Ok(IdentifiedStop::NotRunning),
                Some(start) if start != identity.start => Ok(IdentifiedStop::Replaced),
                Some(_) => stop_recorded(identity, grace, self.reap_return).await,
            };
        };
        control.request_stop(grace);
        // The stop asks for at most `grace` before the reaper kills, so the
        // caller waits that and the return bound, and no longer.
        match definitive_within(
            &control,
            identity,
            grace.saturating_add(control.reap_return),
        )
        .await
        {
            Ok(_) => Ok(IdentifiedStop::Stopped),
            Err(unresolved) => Err(unresolved.into()),
        }
    }
}

/// Stop a process that this manager did not launch, such as the child of a
/// manager that is gone. No handle pins its pid, so the authority is the
/// recorded start identity, read again immediately before each signal
/// (TRAITS-FROZEN, Amendment 5, rule 9), and the grace and the kill are those
/// of an owned child. Nobody here can reap it: it is stopped once no live
/// process has that identity. One still there after the kill is an error, so
/// the caller keeps its duty.
///
/// A read and the signal behind it are two operations. Between the `stat` read
/// that matched and the `kill` lie its parse and one comparison, and nothing
/// here stops the pid from changing hands in that interval. A recorded process
/// that has left its group while others remain in it is signalled through that
/// group alone, so its stop stays unconfirmed.
async fn stop_recorded(
    identity: &ProcessIdentity,
    grace: Duration,
    reap_return: Duration,
) -> Result<IdentifiedStop> {
    let targets = recorded_targets(identity.pid)
        .ok_or_else(|| Error::other("recorded pid names no process group"))?;
    // What does not come from the `stat` read is worked out before it.
    let ticks = recorded_ticks(&identity.start, &boot_id()?);
    let stat = format!("/proc/{}/stat", identity.pid);
    let recorded = || -> Result<bool> {
        let live = kernel_ticks_from_stat(std::fs::read(&stat))?;
        Ok(live.is_some_and(|live| ticks == Some(live)))
    };
    for (signal, bound) in [
        (nix::sys::signal::Signal::SIGTERM, grace),
        (nix::sys::signal::Signal::SIGKILL, reap_return),
    ] {
        signal_recorded(targets, recorded, |target| {
            nix::sys::signal::kill(target, signal)
        })?;
        let deadline = tokio::time::Instant::now() + bound;
        loop {
            if !recorded()? {
                return Ok(IdentifiedStop::Stopped);
            }
            if tokio::time::Instant::now() >= deadline {
                break;
            }
            tokio::time::sleep(TICK).await;
        }
    }
    Err(Error::other("stop requested but exit unconfirmed"))
}

/// Offline restore needs proof that the entire recorded group has exited.
/// This path is separate from the running manager's leader settlement.
pub(crate) struct RecordedGroup {
    pid: nix::unistd::Pid,
    group: nix::unistd::Pid,
    stat: String,
    ticks: u64,
}

impl RecordedGroup {
    /// Prepare all fixed inputs and check that the recorded process really
    /// leads the group, or that the group has already gone.
    pub(crate) fn prepare(identity: &ProcessIdentity) -> Result<Self> {
        let (pid, group) = recorded_targets(identity.pid)
            .ok_or_else(|| Error::other("recorded pid names no process group"))?;
        let ticks = recorded_ticks(&identity.start, &boot_id()?).ok_or_else(|| {
            Error::other("the recorded start cannot identify a process of this boot")
        })?;
        let target = Self {
            pid,
            group,
            stat: format!("/proc/{pid}/stat"),
            ticks,
        };
        if !target.verified_leader()? && target.exists()? {
            return Err(Error::other("the group exists without its verified leader"));
        }
        Ok(target)
    }

    /// Tests the group with signal zero. Any member, including one we could
    /// not signal, withholds proof that the group has exited.
    fn exists(&self) -> Result<bool> {
        Self::group_exists(self.group)
    }

    fn group_exists(group: nix::unistd::Pid) -> Result<bool> {
        match nix::sys::signal::kill(group, None) {
            Ok(()) | Err(Errno::EPERM) => Ok(true),
            Err(Errno::ESRCH) => Ok(false),
            Err(error) => Err(io_error(error.into())),
        }
    }

    /// Without a verified leader, a group may only be checked for existence.
    /// Only evidence from this boot can denote this group.
    pub(crate) fn remains_without_leader(pid: u32, start: &str) -> Result<bool> {
        let Some((_, group)) = recorded_targets(pid) else {
            return Ok(false);
        };
        let start = ProcessStart::from_recorded(start)?;
        Ok(recorded_ticks(&start, &boot_id()?).is_some() && Self::group_exists(group)?)
    }

    fn verified_leader(&self) -> Result<bool> {
        let pgid = nix::unistd::getpgid(Some(self.pid));
        let ticks = kernel_ticks_from_stat(std::fs::read(&self.stat))?;
        if ticks != Some(self.ticks) {
            return Ok(false);
        }
        if pgid != Ok(self.pid) {
            return Err(Error::other("the recorded process does not lead its group"));
        }
        Ok(true)
    }

    /// Stop a prepared group synchronously without a worker per target. A
    /// surviving member can withhold success, but cannot authorize escalation.
    pub(crate) fn stop(self) -> Result<IdentifiedStop> {
        use nix::sys::signal::{Signal, kill};

        let mut signalled = false;
        for (signal, bound) in [
            (Signal::SIGTERM, DEFAULT_KILL_GRACE),
            (Signal::SIGKILL, REAP_RETURN),
        ] {
            if !self.exists()? {
                break;
            }
            // Re-read the start identity immediately before each delivery.
            // After leader exit there is no safe authority for another send.
            if self.verified_leader()? {
                match kill(self.group, signal) {
                    Ok(()) => signalled = true,
                    Err(Errno::ESRCH) => (),
                    Err(error) => return Err(io_error(error.into())),
                }
            } else if signalled {
                break;
            } else {
                return Err(Error::other("the group exists without its verified leader"));
            }
            let deadline = Instant::now() + bound;
            while self.exists()? && Instant::now() < deadline {
                std::thread::sleep(TICK);
            }
        }
        if self.exists()? {
            return Err(Error::other("group exit unconfirmed; members remain"));
        }
        Ok(if signalled {
            IdentifiedStop::Stopped
        } else {
            IdentifiedStop::NotRunning
        })
    }
}

/// Send one signal to a recorded process: to the group that its pid leads, or,
/// when that fails, to the pid alone. A failed group signal can mean that the
/// group is gone and its number free, so each send is behind a read of its own,
/// and a read that fails sends nothing.
fn signal_recorded(
    (pid, group): (nix::unistd::Pid, nix::unistd::Pid),
    mut recorded: impl FnMut() -> Result<bool>,
    mut send: impl FnMut(nix::unistd::Pid) -> nix::Result<()>,
) -> Result<()> {
    if recorded()? && send(group).is_err() && recorded()? {
        let _ = send(pid);
    }
    Ok(())
}

/// The start tick that a process of the boot `boot` has to report to have the
/// identity `start`, or `None` when none can have it. Only the exact text that
/// [`kernel_start`] writes is accepted.
fn recorded_ticks(start: &ProcessStart, boot: &str) -> Option<u64> {
    let text = start
        .as_str()
        .strip_prefix("linux:")?
        .strip_prefix(boot)?
        .strip_prefix(':')?;
    text.parse()
        .ok()
        .filter(|ticks: &u64| ticks.to_string() == text)
}

/// The `kill` targets of a recorded pid: the pid itself, and the process group
/// that it leads. Pid 1 has neither: `kill(-1)` reaches every process that the
/// caller may signal.
fn recorded_targets(pid: u32) -> Option<(nix::unistd::Pid, nix::unistd::Pid)> {
    i32::try_from(pid).ok().filter(|pid| *pid > 1).map(|pid| {
        (
            nix::unistd::Pid::from_raw(pid),
            nix::unistd::Pid::from_raw(-pid),
        )
    })
}

/// What a caller that asked for a stop is told, within `bound` and no longer.
/// Only the original reaper's definitive proof is [`Ok`]: an affirmed advisory
/// is not enough (the reaper may have ended without publishing, which reads
/// [`Completion::Lost`]), an empty or dropped advisory is answered at once with
/// what the proof is then, and silence through the bound is [`ReapUnresolved`]
/// for this exact child. The reaper keeps the child and its admission, and
/// nothing is signalled here.
async fn definitive_within(
    control: &Arc<Control>,
    identity: &ProcessIdentity,
    bound: Duration,
) -> std::result::Result<ExitOutcome, ReapUnresolved> {
    let completion = control.original_completion(identity);
    let deadline = tokio::time::Instant::now() + bound;
    let state = match tokio::time::timeout_at(deadline, control.exit.wait()).await {
        // Affirmed: the definitive proof is published before it, or never.
        Ok(advisory) if advisory.code.is_some() || advisory.signal.is_some() => {
            completion.wait_until(deadline).await
        }
        _ => completion.state(),
    };
    match state {
        Completion::Reaped(outcome) => Ok(outcome),
        state => {
            control.unresolved.store(true, Ordering::SeqCst);
            Err(ReapUnresolved::new(completion, state))
        }
    }
}

/// Assembly's cleanup owner during released-child delivery. Its synchronous
/// Drop wakes the independent native reaper; it needs no async runtime to kill.
pub struct ReleasedChildGuard {
    control: Option<Arc<Control>>,
    identity: ProcessIdentity,
}
impl ReleasedChildGuard {
    pub fn disarm(mut self) {
        self.control.take();
    }

    fn control(&self) -> Result<&Arc<Control>> {
        self.control
            .as_ref()
            .ok_or_else(|| Error::other("child guard disarmed"))
    }

    /// The definitive completion of this exact child. Its evidence is the
    /// native reaper's, never a reread of the number.
    pub fn completion(&self) -> Result<OriginalCompletion> {
        Ok(self.control()?.original_completion(&self.identity))
    }

    /// Ask the native reaper to stop the child, then wait for its definitive
    /// proof through any number of failed reap observations. This guard stays
    /// with the caller, so a caller that bounds the wait keeps its custody and
    /// may ask again. [`Error`] only when the reaper ended without proof, which
    /// says nothing about whether the child is gone.
    async fn prove_reap(&self) -> Result<ExitOutcome> {
        let completion = self.completion()?;
        self.control()?.cancel();
        match proof_wait(&completion.rx).await {
            Completion::Reaped(outcome) => Ok(outcome),
            state => Err(ReapUnresolved::new(completion, state).into()),
        }
    }

    /// [`Self::prove_reap`] with a bound on how long the caller waits. At the
    /// bound it returns [`ReapUnresolved`] and nothing else changes: the guard
    /// stays with the caller, the native reaper keeps the child and its
    /// admission, and no further signal is sent. The bound is for the caller's
    /// return, never a reason to think the child is gone.
    pub async fn prove_reap_within(&self, bound: Duration) -> Result<ExitOutcome> {
        match tokio::time::timeout(bound, self.prove_reap()).await {
            Ok(result) => result,
            Err(_) => {
                self.control()?.unresolved.store(true, Ordering::SeqCst);
                let completion = self.completion()?;
                match completion.state() {
                    Completion::Reaped(outcome) => Ok(outcome),
                    state => Err(ReapUnresolved::new(completion, state).into()),
                }
            }
        }
    }

    /// The bound a consuming abort applies for its caller.
    pub fn return_bound(&self) -> Duration {
        self.control
            .as_ref()
            .map_or(REAP_RETURN, |control| control.reap_return)
    }

    /// Stop the child and wait for its proof for at most [`Self::return_bound`].
    /// Past it the caller gets [`ReapUnresolved`]: the guard is gone but the
    /// reaper still owns the child and its admission, the exact attempt is
    /// listed by [`LinuxHeldProcessManager::unresolved_reaps`], and
    /// [`LinuxHeldProcessManager::retain_child`] asks again.
    pub async fn abort(self) -> Result<()> {
        self.prove_reap_within(self.return_bound()).await.map(drop)
    }
}
impl Drop for ReleasedChildGuard {
    fn drop(&mut self) {
        if let Some(control) = &self.control {
            control.cancel();
        }
    }
}

struct BoundSupervisor {
    identity: ProcessIdentity,
    control: Arc<Control>,
}
#[async_trait]
impl ProcessManager for BoundSupervisor {
    fn is_alive(&self, pid: u32) -> bool {
        pid == self.identity.pid && self.control.exit.try_get().is_none()
    }
    fn kill(&self, pid: u32, signal: Signal) {
        if pid == self.identity.pid && !self.control.request_signal(signal) {
            tracing::debug!(pid, "owned signal request refused; closed or full");
        }
    }
    async fn kill_with_grace(&self, pid: u32, grace: Duration) {
        if pid != self.identity.pid {
            return;
        }
        self.control.request_stop(grace);
        let bound = grace.saturating_add(self.control.reap_return);
        if let Err(unresolved) = definitive_within(&self.control, &self.identity, bound).await {
            tracing::error!(pid, state = ?unresolved.state, "owned stop unresolved; admission retained");
        }
    }
    fn spawn(
        &self,
        _command: &str,
        _args: &[String],
        _options: orch_core::process::SpawnOptions,
    ) -> Result<SpawnedChild> {
        Err(Error::other("a bound supervisor cannot spawn"))
    }
}
fn signal_child(
    child: &Child,
    signal: Signal,
    #[cfg(any(test, feature = "test-support"))] faults: &ReapFaults,
) -> bool {
    #[cfg(any(test, feature = "test-support"))]
    faults.signals.fetch_add(1, Ordering::SeqCst);
    let signal = match signal {
        Signal::Term => nix::sys::signal::Signal::SIGTERM,
        Signal::Kill => nix::sys::signal::Signal::SIGKILL,
        Signal::Int => nix::sys::signal::Signal::SIGINT,
        Signal::Hup => nix::sys::signal::Signal::SIGHUP,
    };
    let pid = child.id() as i32;
    nix::sys::signal::kill(nix::unistd::Pid::from_raw(-pid), signal).is_ok()
        || nix::sys::signal::kill(nix::unistd::Pid::from_raw(pid), signal).is_ok()
}

/// The answer of a native launch thread to its caller.
enum LaunchReply {
    /// The child is created, set up and held.
    Held(HeldChild),
    /// The thread proved no child exists: the failure came before the spawn, or
    /// the spawn failed.
    NeverLaunched(Error),
    /// The child exists and its setup was refused. The thread now kills and
    /// waits for it, without any caller waiting on that.
    SetupRefused(Error),
}

/// Says the launch never created a child, unless it is disarmed first. Held by
/// the launch future from its first poll until its thread is authorised, so a
/// future dropped or refused in between is the only exit that may claim it.
struct Prethread(Option<LaunchRecord>);
impl Drop for Prethread {
    fn drop(&mut self) {
        if let Some(record) = self.0.take() {
            record.never_launched();
        }
    }
}

/// A launch counted while it waits at its work admission.
#[cfg(any(test, feature = "test-support"))]
struct Queued<'a>(&'a ReapFaults);
#[cfg(any(test, feature = "test-support"))]
impl<'a> Queued<'a> {
    fn new(faults: &'a ReapFaults) -> Self {
        faults.work_waiters.fetch_add(1, Ordering::SeqCst);
        Self(faults)
    }
}
#[cfg(any(test, feature = "test-support"))]
impl Drop for Queued<'_> {
    fn drop(&mut self) {
        self.0.work_waiters.fetch_sub(1, Ordering::SeqCst);
    }
}

struct Resources {
    slot: Option<OwnedSemaphorePermit>,
    lease: Option<WorkLease>,
}
impl Drop for Resources {
    fn drop(&mut self) {
        // Idle observers must see admission returned as well as the child reaped.
        drop(self.slot.take());
        drop(self.lease.take());
    }
}
fn workspace_error(source: impl std::fmt::Display) -> Error {
    Error::Domain(orch_domain::DomainError::Workspace {
        message: format!("held workspace handoff refused: {source}"),
        hint: None,
    })
}

fn definitive_wait(
    child: &mut Child,
    initial: Option<std::io::Result<std::process::ExitStatus>>,
    notifier: &orch_core::process::ExitNotifier,
    #[cfg(any(test, feature = "test-support"))] faults: &ReapFaults,
) -> std::process::ExitStatus {
    let mut status = initial.unwrap_or_else(|| child.wait());
    #[cfg(any(test, feature = "test-support"))]
    if faults.fail_wait.swap(false, Ordering::SeqCst) {
        status = Err(std::io::Error::other("injected wait failure"));
    }
    loop {
        match status {
            Ok(status) => return status,
            Err(error) => {
                // An inconclusive wait never discharges ownership or admission.
                // Do not signal this numeric PID again: an outside reaper may
                // have consumed it. Retain the Child and retry only wait. The
                // advisory signal keeps this empty first outcome; the
                // definitive proof is published only when a wait succeeds.
                tracing::error!(pid=child.id(),error=%error,"child reap unresolved; retaining admission");
                notifier.notify(ExitOutcome::default());
                #[cfg(any(test, feature = "test-support"))]
                {
                    faults.wait_failed.store(true, Ordering::SeqCst);
                    let end = Instant::now() + FAULT_WATCHDOG;
                    while !faults.resume.load(Ordering::SeqCst) && Instant::now() < end {
                        std::thread::sleep(TICK);
                    }
                }
                std::thread::sleep(Duration::from_millis(100));
                status = child.wait();
            }
        }
    }
}

/// Publish the reaper's result once the child is reaped and its admission is
/// returned. The definitive proof goes first, so an affirmed advisory outcome is
/// never seen without it.
fn settle(
    proof: &watch::Sender<Completion>,
    advisory: orch_core::process::ExitNotifier,
    status: std::process::ExitStatus,
    #[cfg(any(test, feature = "test-support"))] faults: &ReapFaults,
    #[cfg(any(test, feature = "test-support"))] latch: Option<&LatchState>,
    #[cfg(any(test, feature = "test-support"))] identity: Option<ProcessIdentity>,
) {
    let outcome = outcome(status);
    // Injected early loss: the advisory is gone before anything is published
    // and before the barrier that holds the proof.
    #[cfg(any(test, feature = "test-support"))]
    let advisory = match identity {
        Some(identity) if faults.drop_advisory_early.swap(false, Ordering::SeqCst) => {
            drop(advisory);
            faults
                .advisory_lost_early
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .push(identity);
            None
        }
        _ => Some(advisory),
    };
    #[cfg(any(test, feature = "test-support"))]
    faults.pause(SettleStage::BeforeProof);
    #[cfg(any(test, feature = "test-support"))]
    let lost = faults.lose_proof.swap(false, Ordering::SeqCst);
    #[cfg(any(test, feature = "test-support"))]
    if lost {
        faults.lost.fetch_add(1, Ordering::SeqCst);
    }
    // The child is reaped and its admission is returned. A harness that holds
    // this latch holds the publication, and nothing here lets it go: a watchdog
    // expiry ends the reaper without a proof rather than publishing one late.
    #[cfg(any(test, feature = "test-support"))]
    if latch.is_some_and(|latch| !latch.park()) {
        // The harness made this reaper lose its proof, as `lose_proof` does.
        faults.lost.fetch_add(1, Ordering::SeqCst);
        return;
    }
    #[cfg(not(any(test, feature = "test-support")))]
    let lost = false;
    if outcome.is_affirmed() && !lost {
        proof.send_replace(Completion::Reaped(outcome));
    }
    #[cfg(any(test, feature = "test-support"))]
    faults.pause(SettleStage::AfterProof);
    #[cfg(any(test, feature = "test-support"))]
    if faults.drop_advisory.swap(false, Ordering::SeqCst) {
        drop(advisory);
        return;
    }
    #[cfg(any(test, feature = "test-support"))]
    if let Some(advisory) = advisory {
        advisory.notify(outcome);
    }
    #[cfg(not(any(test, feature = "test-support")))]
    advisory.notify(outcome);
}

fn outcome(status: std::process::ExitStatus) -> ExitOutcome {
    ExitOutcome {
        code: status.code(),
        signal: status.signal(),
    }
}
fn kill_owned(
    child: &mut Child,
    #[cfg(any(test, feature = "test-support"))] faults: &ReapFaults,
) -> bool {
    #[cfg(any(test, feature = "test-support"))]
    faults.signals.fetch_add(1, Ordering::SeqCst);
    // The worker owns the unreaped Child. Its PID cannot be reused before wait.
    let pid = child.id() as i32;
    let group = nix::sys::signal::kill(
        nix::unistd::Pid::from_raw(-pid),
        nix::sys::signal::Signal::SIGKILL,
    );
    let leader = child.kill();
    group.is_ok() || leader.is_ok()
}

struct Owner {
    identity: ProcessIdentity,
    control: Arc<Control>,
    token: [u8; 16],
    input: Option<tokio::process::ChildStdin>,
    output: Option<tokio::process::ChildStdout>,
    error: Option<tokio::process::ChildStderr>,
    pipe: bool,
    released: bool,
    work: Arc<SpawnWork>,
    /// The manager's reaper faults, set once the setup succeeded, so the
    /// release frame can be observed. Production builds carry none of it.
    #[cfg(any(test, feature = "test-support"))]
    faults: Option<Arc<ReapFaults>>,
}
impl Drop for Owner {
    fn drop(&mut self) {
        if !self.released {
            self.control.cancel();
        }
    }
}
#[async_trait]
impl HeldOwner for Owner {
    fn identity(&self) -> &ProcessIdentity {
        &self.identity
    }
    fn try_exit(&self) -> Option<ExitOutcome> {
        self.control.exit.try_get()
    }
    fn release(mut self: Box<Self>) -> Result<SpawnedChild> {
        let control = self.control.clone();
        let _transition = control.transition.lock().unwrap_or_else(|e| e.into_inner());
        if self.control.aborted.load(Ordering::SeqCst)
            || self.control.shutdown.get().is_some()
            || self.work.is_sealed()
            || self.try_exit().is_some()
            || kernel_start(self.identity.pid)?.as_ref() != Some(&self.identity.start)
        {
            return Err(Error::other("held child unavailable"));
        }
        empty(
            self.output
                .as_ref()
                .ok_or_else(|| Error::other("missing stdout"))?,
        )?;
        empty(
            self.error
                .as_ref()
                .ok_or_else(|| Error::other("missing stderr"))?,
        )?;
        let mut payload = self.token.to_vec();
        payload.extend(self.identity.pid.to_le_bytes());
        payload.extend(std::process::id().to_le_bytes());
        let frame = frame(5, &payload);
        if RELEASE_DEADLINE
            .try_with(|deadline| tokio::time::Instant::now() >= *deadline)
            .unwrap_or(false)
        {
            return Err(Error::other("supervised lease renewal deadline elapsed"));
        }
        #[cfg(any(test, feature = "test-support"))]
        if let Some(faults) = &self.faults {
            faults
                .frames
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .push(self.identity.clone());
        }
        if nix::unistd::write(
            self.input
                .as_ref()
                .ok_or_else(|| Error::other("missing stdin"))?,
            &frame,
        )
        .map_err(|error| io_error(error.into()))?
            != frame.len()
        {
            return Err(Error::other("partial held release"));
        }
        self.control.released.store(true, Ordering::SeqCst);
        self.released = true;
        Ok(SpawnedChild::from_tokio(
            self.identity.pid,
            self.output.take(),
            self.error.take(),
            if self.pipe { self.input.take() } else { None },
            self.control.exit.clone(),
        ))
    }
    /// Ask the native reaper to stop the held child and wait for its
    /// definitive proof for at most the manager's return bound. The bound is
    /// for the caller's return only: the reaper keeps the child and its
    /// admission, and is asked nothing more. Without that proof by then (an
    /// empty or dropped advisory, silence through the bound, or a reaper that
    /// ended without proof, even after an affirmed advisory) the result is
    /// [`ReapUnresolved`] for this exact child,
    /// carrying its proof capability, so the caller can still drive its own
    /// cleanup and ask again. Never evidence that the child is gone.
    async fn abort(self: Box<Self>) -> Result<()> {
        self.control.cancel();
        let control = self.control.clone();
        let identity = self.identity.clone();
        drop(self);
        definitive_within(&control, &identity, control.reap_return)
            .await
            .map(drop)
            .map_err(Error::from)
    }
}
fn empty(fd: &impl AsFd) -> Result<()> {
    match nix::unistd::read(fd, &mut [0u8; 1]) {
        Err(Errno::EAGAIN) => Ok(()),
        _ => Err(Error::other("unexpected held output or closed pipe")),
    }
}
fn nonblocking(fd: &impl AsFd) -> Result<()> {
    let flags = fcntl(fd, FcntlArg::F_GETFL).map_err(|error| io_error(error.into()))?;
    fcntl(
        fd,
        FcntlArg::F_SETFL(OFlag::from_bits_truncate(flags) | OFlag::O_NONBLOCK),
    )
    .map_err(|error| io_error(error.into()))?;
    Ok(())
}
fn frame(kind: u8, payload: &[u8]) -> Vec<u8> {
    let mut result = b"OHLB\x01\0\0\0".to_vec();
    result[5] = kind;
    result.extend((payload.len() as u32).to_le_bytes());
    result.extend(payload);
    result
}
fn transfer(
    io: &mut impl Read,
    bytes: &mut [u8],
    deadline: Instant,
    control: &Control,
    work: &SpawnWork,
) -> Result<()> {
    let mut offset = 0;
    while offset < bytes.len() {
        control.check(work)?;
        if Instant::now() >= deadline {
            return Err(Error::other("held setup deadline"));
        }
        match io.read(&mut bytes[offset..]) {
            Ok(0) => return Err(Error::other("held setup channel closed")),
            Ok(n) => offset += n,
            Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => std::thread::sleep(TICK),
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => {}
            Err(e) => return Err(io_error(e)),
        }
    }
    Ok(())
}
fn send_bytes(
    io: &mut impl Write,
    bytes: &[u8],
    deadline: Instant,
    control: &Control,
    work: &SpawnWork,
) -> Result<()> {
    let mut offset = 0;
    while offset < bytes.len() {
        control.check(work)?;
        if Instant::now() >= deadline {
            return Err(Error::other("held setup deadline"));
        }
        match io.write(&bytes[offset..]) {
            Ok(0) => return Err(Error::other("held setup channel closed")),
            Ok(n) => offset += n,
            Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => std::thread::sleep(TICK),
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => {}
            Err(e) => return Err(io_error(e)),
        }
    }
    Ok(())
}
fn answer(
    io: &mut impl Read,
    kind: u8,
    expected: &[u8],
    deadline: Instant,
    control: &Control,
    work: &SpawnWork,
) -> Result<()> {
    let mut bytes = vec![0; 12 + expected.len()];
    transfer(io, &mut bytes, deadline, control, work)?;
    if bytes != frame(kind, expected) {
        return Err(Error::other("invalid held setup answer"));
    }
    Ok(())
}
struct Launch {
    token: [u8; 16],
    payload: Vec<u8>,
    argc: usize,
    envc: usize,
    expected: (u64, u64),
    ready_deadline: Instant,
}
fn prepare(
    child: &mut Child,
    launch: Launch,
    control: &Arc<Control>,
    work: &Arc<SpawnWork>,
    #[cfg(test)] hooks: &Hooks,
) -> Result<Owner> {
    let Launch {
        token,
        payload,
        argc,
        envc,
        expected,
        ready_deadline,
    } = launch;
    let deadline = ready_deadline;
    let mut input = child
        .stdin
        .take()
        .ok_or_else(|| Error::other("missing bootstrap stdin"))?;
    let output = child
        .stdout
        .take()
        .ok_or_else(|| Error::other("missing bootstrap stdout"))?;
    let mut error = child
        .stderr
        .take()
        .ok_or_else(|| Error::other("missing bootstrap stderr"))?;
    nonblocking(&input)?;
    nonblocking(&output)?;
    nonblocking(&error)?;
    let mut hello = std::process::id().to_le_bytes().to_vec();
    hello.extend(token);
    send_bytes(&mut input, &frame(1, &hello), deadline, control, work)?;
    let mut ready = child.id().to_le_bytes().to_vec();
    ready.extend(std::process::id().to_le_bytes());
    ready.extend(token);
    answer(&mut error, 2, &ready, deadline, control, work)?;
    let identity = ProcessIdentity {
        pid: child.id(),
        start: kernel_start(child.id())?
            .ok_or_else(|| Error::other("held identity unavailable"))?,
    };
    *control.identity.lock().unwrap_or_else(|e| e.into_inner()) = Some(identity.clone());
    // cwd was installed through the checked descriptor; compare its held object
    // with the kernel cwd before any agent environment is transmitted.
    let cwd = std::fs::metadata(format!("/proc/{}/cwd", child.id())).map_err(workspace_error)?;
    // Expected device/inode are supplied by the descriptor before it is closed.
    if (cwd.dev(), cwd.ino()) != expected {
        return Err(workspace_error("held cwd mismatch"));
    }
    #[cfg(test)]
    hooks.launches.fetch_add(1, Ordering::SeqCst);
    send_bytes(
        &mut input,
        &frame(3, &payload),
        Instant::now() + DEADLINE,
        control,
        work,
    )?;
    let mut held = token.to_vec();
    held.extend((argc as u32).to_le_bytes());
    held.extend((envc as u32).to_le_bytes());
    answer(
        &mut error,
        4,
        &held,
        Instant::now() + DEADLINE,
        control,
        work,
    )?;
    empty(&output)?;
    empty(&error)?;
    Ok(Owner {
        identity,
        control: control.clone(),
        token,
        input: Some(tokio::process::ChildStdin::from_std(input).map_err(io_error)?),
        output: Some(tokio::process::ChildStdout::from_std(output).map_err(io_error)?),
        error: Some(tokio::process::ChildStderr::from_std(error).map_err(io_error)?),
        pipe: payload[16] == 1,
        released: false,
        work: work.clone(),
        #[cfg(any(test, feature = "test-support"))]
        faults: None,
    })
}
pub(crate) fn kernel_start(pid: u32) -> Result<Option<ProcessStart>> {
    if pid == 0 || pid > i32::MAX as u32 {
        return Ok(None);
    }
    kernel_start_from_stat(std::fs::read(format!("/proc/{pid}/stat")))
}

fn kernel_start_from_stat(stat: std::io::Result<Vec<u8>>) -> Result<Option<ProcessStart>> {
    let Some(ticks) = kernel_ticks_from_stat(stat)? else {
        return Ok(None);
    };
    Ok(Some(ProcessStart::from_recorded(&format!(
        "linux:{}:{ticks}",
        boot_id()?
    ))?))
}

/// The start tick of a live process, from what its `stat` file read returned.
fn kernel_ticks_from_stat(stat: std::io::Result<Vec<u8>>) -> Result<Option<u64>> {
    let stat = match stat {
        Ok(stat) => stat,
        Err(e)
            if e.kind() == std::io::ErrorKind::NotFound
                || e.raw_os_error() == Some(Errno::ESRCH as i32) =>
        {
            return Ok(None);
        }
        Err(e) => return Err(io_error(e)),
    };
    // The comm field is opaque bytes and can itself contain ") ".
    let end_comm = stat
        .windows(2)
        .rposition(|pair| pair == b") ")
        .ok_or_else(|| Error::other("invalid kernel process stat"))?;
    let mut fields = stat[end_comm + 2..]
        .split(u8::is_ascii_whitespace)
        .filter(|field| !field.is_empty());
    let state = fields
        .next()
        .ok_or_else(|| Error::other("invalid kernel process stat"))?;
    let start = fields
        .nth(18) // starttime is field 22, after the state (field 3).
        .ok_or_else(|| Error::other("invalid kernel process stat"))?;
    if matches!(state, b"Z" | b"X") {
        return Ok(None);
    }
    let ticks = std::str::from_utf8(start)
        .ok()
        .and_then(|start| start.parse::<u64>().ok())
        .ok_or_else(|| Error::other("invalid kernel start ticks"))?;
    Ok(Some(ticks))
}

fn boot_id() -> Result<String> {
    let boot = std::fs::read_to_string("/proc/sys/kernel/random/boot_id").map_err(io_error)?;
    Ok(boot.trim().to_owned())
}
fn encode(
    request: &HeldSpawn<'_>,
    snapshot: Option<&EnvSnapshot>,
    token: [u8; 16],
) -> Result<(Vec<u8>, usize)> {
    let inherited = snapshot.map_or_else(
        || std::env::vars_os().collect::<Vec<_>>(),
        |s| s.base.clone(),
    );
    let removed = if request.inherit_env == EnvInheritance::WithoutSecrets {
        let passthrough = inherited
            .iter()
            .find(|(key, _)| key == REMOTE_ENV_PASSTHROUGH)
            .map(|(_, value)| value.as_os_str());
        secret_env_names(inherited.clone(), passthrough)
    } else {
        Vec::new()
    };
    let mut env: BTreeMap<OsString, OsString> = inherited
        .into_iter()
        .filter(|(key, _)| !removed.contains(key))
        .collect();
    for (key, value) in &request.env {
        env.insert(key.into(), value.into());
    }
    if let Some(snapshot) = snapshot {
        for (key, value) in &snapshot.forced {
            env.insert(key.into(), value.into());
        }
    }
    if request.args.len() > 4096 || env.len() > 4096 {
        return Err(Error::invalid_arguments("held launch count exceeds limit"));
    }
    let mut payload = token.to_vec();
    payload.extend([u8::from(request.stdin == StdioMode::Pipe), 0, 0, 0]);
    payload.extend((request.args.len() as u32).to_le_bytes());
    payload.extend((env.len() as u32).to_le_bytes());
    let mut total = 0;
    let mut string = |bytes: &[u8], nonempty: bool| -> Result<()> {
        total += bytes.len();
        if bytes.contains(&0)
            || bytes.len() > 131071
            || total > 2097152
            || (nonempty && bytes.is_empty())
        {
            return Err(Error::invalid_arguments("invalid held launch string"));
        }
        payload.extend((bytes.len() as u32).to_le_bytes());
        payload.extend(bytes);
        Ok(())
    };
    string(request.command.as_bytes(), true)?;
    for arg in request.args {
        string(arg.as_bytes(), false)?;
    }
    for (key, value) in &env {
        if key.as_bytes().contains(&b'=') {
            return Err(Error::invalid_arguments("invalid held environment name"));
        }
        string(key.as_bytes(), true)?;
        string(value.as_bytes(), false)?;
    }
    if payload.len() > 2162688 {
        return Err(Error::invalid_arguments("held launch frame exceeds limit"));
    }
    Ok((payload, env.len()))
}

fn io_error(source: std::io::Error) -> Error {
    Error::Io {
        context: "held process I/O".into(),
        path: None,
        source,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use orch_core::process::{
        EnvInheritance, HeldEntry, HeldProcessManager, HeldSpawn, NoopSpawnAdmission,
        SpawnAdmission, StdioMode,
    };
    use tokio::io::AsyncReadExt;

    #[test]
    fn held_work_child_observation_is_one_shot_keyed_by_entry_identity() {
        let temp = tempfile::tempdir().expect("invented held tempdir");
        let other = tempfile::tempdir().expect("second invented held tempdir");
        let armed = observe_held_work_children(temp.path())
            .expect("register opened held directory identity");
        assert!(armed.is_armed());
        assert_eq!(armed.children(), 0);
        let identity =
            opened_directory_identity(temp.path()).expect("opened held directory identity");
        assert_ne!(
            identity,
            opened_directory_identity(other.path()).expect("other opened directory identity")
        );
        let taken = take_held_work_child_hook(identity).expect("one-shot held take");
        taken.record_child();
        taken.record_child();
        assert_eq!(armed.children(), 2);
        assert!(take_held_work_child_hook(identity).is_none());
        armed.disarm();
        taken.record_child();
        assert_eq!(armed.children(), 2);
    }

    #[test]
    fn held_absent_directory_cannot_return_an_armed_handle() {
        let temp = tempfile::tempdir().expect("invented held tempdir");
        let absent = temp.path().join("absent-entry");
        let failed = observe_held_work_children(&absent);
        assert!(
            failed.is_err(),
            "missing held directory metadata must fail registration"
        );
        std::fs::create_dir(&absent).expect("create directory after failed registration");
        let identity =
            opened_directory_identity(&absent).expect("opened identity after later create");
        assert!(
            take_held_work_child_hook(identity).is_none(),
            "an absent directory must not leave an armed held handle"
        );
        let file_path = temp.path().join("not-a-directory");
        std::fs::write(&file_path, b"x").expect("write non-directory fixture");
        assert!(
            observe_held_work_children(&file_path).is_err(),
            "a non-directory path must fail held registration"
        );
    }

    #[test]
    fn held_duplicate_live_directory_identity_is_rejected() {
        let temp = tempfile::tempdir().expect("invented held tempdir");
        let armed = observe_held_work_children(temp.path()).expect("first live held registration");
        assert!(
            observe_held_work_children(temp.path()).is_err(),
            "a second live registration for the same directory identity must fail"
        );
        armed.disarm();
    }

    #[test]
    fn held_zero_event_disarm_rearms_same_identity_and_old_handle_cannot_steal() {
        let temp = tempfile::tempdir().expect("invented held tempdir");
        let first = observe_held_work_children(temp.path()).expect("first held registration");
        first.disarm();
        assert_eq!(first.children(), 0);
        let live = observe_held_work_children(temp.path())
            .expect("same directory identity rearms after zero-event disarm");
        first.disarm();
        drop(first);
        let identity =
            opened_directory_identity(temp.path()).expect("opened held directory identity");
        let taken =
            take_held_work_child_hook(identity).expect("live held handle keeps rearmed entry");
        taken.record_child();
        assert_eq!(live.children(), 1);
        live.disarm();
    }

    #[test]
    fn held_consumed_handle_reserves_its_key_until_disarm() {
        let temp = tempfile::tempdir().expect("invented held tempdir");
        let identity =
            opened_directory_identity(temp.path()).expect("opened held directory identity");
        let first = observe_held_work_children(temp.path()).expect("first held registration");
        let taken = take_held_work_child_hook(identity).expect("first held take");
        taken.record_child();
        assert_eq!(first.children(), 1);
        assert!(first.is_armed(), "a consumed handle stays armed");
        assert!(
            observe_held_work_children(temp.path()).is_err(),
            "a consumed handle that is still armed must keep its key reserved"
        );
        assert!(
            take_held_work_child_hook(identity).is_none(),
            "a consumed registration is not taken twice"
        );
        first.disarm();
        assert!(!first.is_armed());
        let live =
            observe_held_work_children(temp.path()).expect("same identity rearms after disarm");
        // The stale handles cannot take or release the replacement's entry.
        drop(first);
        drop(taken);
        let next =
            take_held_work_child_hook(identity).expect("replacement keeps the rearmed entry");
        assert!(
            Arc::ptr_eq(&next.inner, &live.inner),
            "the next event belongs to the replacement"
        );
        next.record_child();
        assert_eq!(live.children(), 1);
        live.disarm();
    }

    #[test]
    fn held_dropped_handle_releases_its_key() {
        let temp = tempfile::tempdir().expect("invented held tempdir");
        let identity =
            opened_directory_identity(temp.path()).expect("opened held directory identity");
        let dropped = observe_held_work_children(temp.path()).expect("first held registration");
        drop(dropped);
        let live =
            observe_held_work_children(temp.path()).expect("a dropped handle reserves nothing");
        let taken = take_held_work_child_hook(identity).expect("live handle owns the entry");
        assert!(Arc::ptr_eq(&taken.inner, &live.inner));
        taken.record_child();
        assert_eq!(live.children(), 1);
        live.disarm();
    }

    #[test]
    fn held_fifo_registration_fails_at_open_without_waiting() {
        let temp = tempfile::tempdir().expect("invented held tempdir");
        let fifo = temp.path().join("entry-fifo");
        // Readable and writable by the owner, so only its type can refuse it.
        let fifo_mode = nix::sys::stat::Mode::S_IRUSR | nix::sys::stat::Mode::S_IWUSR;
        nix::unistd::mkfifo(&fifo, fifo_mode).expect("create FIFO fixture");
        // No writer will ever open the FIFO: a plain open would block here.
        let (sender, receiver) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let outcome = observe_held_work_children(&fifo);
            let _ = sender.send(outcome.is_err());
        });
        let refused = receiver
            .recv_timeout(Duration::from_secs(20))
            .expect("a FIFO must be refused at open, not waited on");
        assert!(refused, "a FIFO is not a held directory identity");
    }

    #[test]
    fn held_disarm_waits_for_in_flight_record() {
        let observation = WorkChildObservation::new();
        let entered = std::sync::Arc::new(std::sync::Barrier::new(2));
        let attempting = std::sync::Arc::new(std::sync::Barrier::new(2));
        let release = std::sync::Arc::new(std::sync::Barrier::new(2));
        let writer = observation.clone();
        let writer_entered = entered.clone();
        let writer_attempting = attempting.clone();
        let writer_release = release.clone();
        // The real record call is paused inside its own critical section until
        // the disarmer has begun calling disarm, so disarm contends for the
        // lock the record already holds.
        let writer_thread = std::thread::spawn(move || {
            let recording = writer.clone();
            with_record_gate_for_test(
                move || {
                    writer_entered.wait();
                    writer_attempting.wait();
                    writer_release.wait();
                },
                move || recording.record_child(),
            );
        });
        entered.wait();
        let disarmer = observation.clone();
        let disarm_thread = std::thread::spawn(move || {
            attempting.wait();
            disarmer.disarm();
        });
        release.wait();
        writer_thread
            .join()
            .expect("in-flight held record thread joins");
        disarm_thread.join().expect("held disarm thread joins");
        assert_eq!(observation.children(), 1);
        observation.record_child();
        assert_eq!(observation.children(), 1);
        assert!(!observation.is_armed());
    }

    #[test]
    fn kernel_start_distinguishes_stat_read_errors() {
        assert!(
            kernel_start_from_stat(Err(Errno::ENOENT.into()))
                .unwrap()
                .is_none()
        );
        let err = kernel_start_from_stat(Err(Errno::EIO.into())).unwrap_err();
        assert!(matches!(
            err,
            Error::Io { source, .. } if source.raw_os_error() == Some(Errno::EIO as i32)
        ));
        assert!(
            kernel_start_from_stat(Err(Errno::ESRCH.into()))
                .unwrap()
                .is_none()
        );
    }

    #[tokio::test]
    async fn idle_notification_follows_admission_release() {
        struct AdmissionAtWake {
            slots: Arc<Semaphore>,
            permits: std::sync::atomic::AtomicUsize,
        }
        impl std::task::Wake for AdmissionAtWake {
            fn wake(self: Arc<Self>) {
                self.wake_by_ref();
            }
            fn wake_by_ref(self: &Arc<Self>) {
                self.permits
                    .store(self.slots.available_permits(), Ordering::SeqCst);
            }
        }

        let work = Arc::new(SpawnWork::default());
        let slots = Arc::new(Semaphore::new(1));
        let resources = Resources {
            slot: Some(slots.clone().acquire_owned().await.unwrap()),
            lease: Some(work.track().unwrap()),
        };
        let observer = Arc::new(AdmissionAtWake {
            slots: slots.clone(),
            permits: std::sync::atomic::AtomicUsize::new(usize::MAX),
        });
        let waker = std::task::Waker::from(observer.clone());
        let mut context = std::task::Context::from_waker(&waker);
        let mut idle = std::pin::pin!(work.wait_idle());
        assert!(std::future::Future::poll(idle.as_mut(), &mut context).is_pending());

        // Observe the notification synchronously, before Resources::drop can
        // advance to its next statement. No scheduler timing is involved.
        drop(resources);
        assert_eq!(observer.permits.load(Ordering::SeqCst), 1);
        assert!(std::future::Future::poll(idle.as_mut(), &mut context).is_ready());
        assert_eq!(slots.available_permits(), 1);
    }

    /// How long a fixture's teardown waits for its original children to be
    /// reaped and their admission returned before it names the failure.
    const TEARDOWN: Duration = Duration::from_secs(20);

    /// What a fixture's teardown owes before its scratch root may be removed:
    /// every injected barrier released, the work sealed, every original child
    /// affirmatively reaped (its definitive proof published, not merely its
    /// admission idle or its number absent) and its admission returned, all
    /// within `bound`. Otherwise the unresolved children are named.
    fn bounded_teardown(
        work: &SpawnWork,
        faults: Option<&ReapFaults>,
        bound: Duration,
    ) -> std::result::Result<(), String> {
        if let Some(faults) = faults {
            faults.resume_reap();
        }
        work.seal();
        let end = Instant::now() + bound;
        let unproved = || faults.map(ReapFaults::unproved).unwrap_or_default();
        while !work.is_idle() || !unproved().is_empty() {
            if Instant::now() >= end {
                return Err(format!(
                    "original-child cleanup unresolved: within {bound:?} the reaper had not \
                     returned its admission (idle: {}) or published the proof of {:?}; a child \
                     of this fixture may still be running",
                    work.is_idle(),
                    unproved(),
                ));
            }
            std::thread::sleep(TICK);
        }
        Ok(())
    }

    /// Disable TempDir deletion before trying to rename an unconfirmed root.
    fn retain_root(
        root: &mut tempfile::TempDir,
        rename: impl Fn(&Path, &Path) -> std::io::Result<()>,
    ) -> String {
        root.disable_cleanup(true);
        let root = root.path();
        let mut kept = root.to_owned().into_os_string();
        kept.push(".retained-unresolved");
        let kept = std::path::PathBuf::from(kept);
        match rename(root, &kept) {
            Ok(()) => format!("root persisted at {kept:?}"),
            Err(error) => {
                format!("root {root:?} retained in place: renaming it to {kept:?} failed ({error})")
            }
        }
    }

    /// Reaps before the caller's temporary directory is removed. If cleanup
    /// cannot be confirmed, takes away its permission to remove itself.
    struct ReapOnFailure<'a> {
        work: Arc<SpawnWork>,
        faults: Mutex<Option<Arc<ReapFaults>>>,
        root: Option<&'a mut tempfile::TempDir>,
    }
    impl<'a> ReapOnFailure<'a> {
        fn new(work: &Arc<SpawnWork>, root: &'a mut tempfile::TempDir) -> Self {
            Self {
                work: work.clone(),
                faults: Mutex::new(None),
                root: Some(root),
            }
        }
        /// A fixture whose root belongs to another process.
        fn unrooted(work: &Arc<SpawnWork>) -> Self {
            Self {
                work: work.clone(),
                faults: Mutex::new(None),
                root: None,
            }
        }
        fn root(&self) -> &tempfile::TempDir {
            self.root.as_deref().expect("rooted fixture")
        }
        /// Own the original children of this manager: its barriers are released
        /// and each child's proof is required before the root goes.
        fn watch(&self, manager: &LinuxHeldProcessManager) {
            *self.faults.lock().unwrap() = Some(manager.reap_faults());
        }
        /// Keep an unconfirmed fixture's root: out of the way of its removal,
        /// or, when that fails, unremovable where it is.
        fn persist_root(&mut self) -> String {
            let Some(root) = self.root.as_deref_mut() else {
                return "no root of its own".into();
            };
            retain_root(root, |from, to| std::fs::rename(from, to))
        }
    }
    impl Drop for ReapOnFailure<'_> {
        fn drop(&mut self) {
            let faults = self
                .faults
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .clone();
            if let Err(message) = bounded_teardown(&self.work, faults.as_deref(), TEARDOWN) {
                let message = format!("{message}; {}", self.persist_root());
                if std::thread::panicking() {
                    eprintln!("{message}");
                } else {
                    panic!("{message}");
                }
            }
        }
    }

    /// Declared after the manager and before [`ReapOnFailure`] is dropped, so
    /// every injected barrier is released before the teardown waits.
    struct ReleaseOnFailure(Arc<ReapFaults>);
    impl Drop for ReleaseOnFailure {
        fn drop(&mut self) {
            self.0.resume_reap();
        }
    }

    /// Await `what` for at most [`TEARDOWN`] and name it when it does not return.
    async fn within<T>(what: &str, future: impl std::future::Future<Output = T>) -> T {
        match tokio::time::timeout(TEARDOWN, future).await {
            Ok(value) => value,
            Err(_) => panic!("bounded wait for {what} elapsed"),
        }
    }

    fn fixture() -> tempfile::TempPath {
        let binary = std::env::current_exe()
            .unwrap()
            .parent()
            .unwrap()
            .parent()
            .unwrap()
            .join("orch");
        assert!(
            binary.is_file(),
            "build the fixture with cargo build -p orch-cli --bin orch"
        );
        let copy = tempfile::NamedTempFile::new().unwrap();
        std::fs::copy(binary, copy.path()).unwrap();
        std::fs::set_permissions(
            copy.path(),
            std::os::unix::fs::PermissionsExt::from_mode(0o700),
        )
        .unwrap();
        copy.into_temp_path()
    }

    #[tokio::test]
    async fn timely_hello_holds_marker_until_release_and_reaps_same_pid() {
        let mut root = tempfile::tempdir().unwrap();
        let work = std::sync::Arc::new(super::super::gate::SpawnWork::default());
        let cleanup = ReapOnFailure::new(&work, &mut root);
        let root = cleanup.root();
        let manager = LinuxHeldProcessManager::new(&fixture(), None, work.clone(), 1).unwrap();
        cleanup.watch(&manager);
        let args = vec!["-c".into(), "printf marker > marker; printf '%s' $$".into()];
        let held = manager
            .spawn_held(
                NoopSpawnAdmission.reserve().await,
                HeldSpawn {
                    command: "/bin/sh",
                    args: &args,
                    entry: HeldEntry::SharedRoot(root.path()),
                    env: Default::default(),
                    stdin: StdioMode::Ignore,
                    inherit_env: EnvInheritance::Full,
                },
            )
            .await
            .unwrap();
        let identity = held.identity().clone();
        assert!(!root.path().join("marker").exists());
        let mut child = held.release().unwrap();
        let mut out = String::new();
        child
            .stdout
            .take()
            .unwrap()
            .read_to_string(&mut out)
            .await
            .unwrap();
        assert_eq!(out, identity.pid.to_string());
        assert!(child.exit.wait().await.success());
        assert!(root.path().join("marker").exists());
        assert!(manager.observe(identity.pid).unwrap().is_none());
        work.wait_idle().await;
    }
    async fn spawn(
        manager: &LinuxHeldProcessManager,
        root: &Path,
        command: &str,
        args: &[String],
        stdin: StdioMode,
    ) -> Result<HeldChild> {
        manager
            .spawn_held(
                NoopSpawnAdmission.reserve().await,
                HeldSpawn {
                    command,
                    args,
                    entry: HeldEntry::SharedRoot(root),
                    env: Default::default(),
                    stdin,
                    inherit_env: EnvInheritance::Full,
                },
            )
            .await
    }

    #[test]
    fn no_recorded_pid_targets_every_process() {
        for pid in [0, 1, u32::MAX] {
            assert_eq!(recorded_targets(pid), None, "pid {pid}");
        }
        let two = nix::unistd::Pid::from_raw(2);
        let group = nix::unistd::Pid::from_raw(-2);
        assert_eq!(recorded_targets(2), Some((two, group)));
    }

    /// A failed group signal can mean that the group is gone, and its number
    /// free. Only a fresh match lets the pid be signalled on its own. No
    /// signal is really sent here.
    #[test]
    fn the_pid_fallback_is_sent_only_behind_a_fresh_identity_read() {
        let (pid, group) = recorded_targets(2).unwrap();
        // A `None` read failed: the identity is uncertain.
        type Case<'a> = (&'a [Option<bool>], nix::Result<()>, &'a [nix::unistd::Pid]);
        let gone = Err(Errno::ESRCH);
        let cases: [Case<'_>; 6] = [
            (&[Some(false)], Ok(()), &[]),
            (&[None], Ok(()), &[]),
            (&[Some(true)], Ok(()), &[group]),
            (&[Some(true), Some(false)], gone, &[group]),
            (&[Some(true), None], gone, &[group]),
            (&[Some(true), Some(true)], gone, &[group, pid]),
        ];
        for (reads, group_reply, sent) in cases {
            let mut scripted = reads.iter();
            let mut targets = Vec::new();
            let result = signal_recorded(
                (pid, group),
                || {
                    let read = scripted.next().expect("no further read");
                    read.ok_or_else(|| Error::other("identity unread"))
                },
                |target| {
                    targets.push(target);
                    if target == group { group_reply } else { Ok(()) }
                },
            );
            assert_eq!(targets, sent, "reads {reads:?}");
            assert_eq!(result.is_err(), reads.contains(&None), "reads {reads:?}");
            assert_eq!(scripted.next(), None, "reads {reads:?}");
        }
    }

    /// A stop compares ticks, so only the exact text of an observation may pass.
    #[test]
    fn recorded_ticks_accept_only_what_an_observation_writes() {
        let ticks =
            |text: &str| recorded_ticks(&ProcessStart::from_recorded(text).unwrap(), "boot");
        assert_eq!(ticks("linux:boot:7"), Some(7));
        for other in [
            "linux:boot:07",
            "linux:boot:+7",
            "linux:other:7",
            "linux:boot:7:1",
            "linux:boot-2:7",
            "linux:boot7",
        ] {
            assert_eq!(ticks(other), None, "{other}");
        }
        let own = kernel_start(std::process::id()).unwrap().unwrap();
        assert!(recorded_ticks(&own, &boot_id().unwrap()).is_some());
    }

    /// A recorded process need not lead a group. This one is a member of its
    /// script's group, so no group has its pid and only the pid can be
    /// signalled. The script is not, and runs on.
    #[tokio::test]
    async fn a_recorded_process_that_leads_no_group_is_stopped_by_its_own_pid() {
        let mut root = tempfile::tempdir().unwrap();
        let work = Arc::new(SpawnWork::default());
        let cleanup = ReapOnFailure::new(&work, &mut root);
        let root = cleanup.root();
        let owner = LinuxHeldProcessManager::new(&fixture(), None, work.clone(), 1).unwrap();
        cleanup.watch(&owner);
        let later =
            LinuxHeldProcessManager::new(&fixture(), None, Arc::new(SpawnWork::default()), 1)
                .unwrap();
        let script = "/bin/sleep 120 & echo $! > member.tmp; /bin/mv member.tmp member; \
                      wait $!; echo $? > status.tmp; /bin/mv status.tmp status; \
                      exec /bin/sleep 120";
        let args = ["-c".into(), script.into()];
        let held = spawn(&owner, root.path(), "/bin/sh", &args, StdioMode::Ignore)
            .await
            .unwrap();
        let leader = held.identity().clone();
        let _child = held.release().unwrap();
        within("the member's pid", async {
            while !root.path().join("member").exists() {
                tokio::time::sleep(TICK).await;
            }
        })
        .await;
        let pid: u32 = std::fs::read_to_string(root.path().join("member"))
            .unwrap()
            .trim()
            .parse()
            .unwrap();
        let member = ProcessIdentity {
            pid,
            start: later.observe(pid).unwrap().unwrap(),
        };

        assert_eq!(
            within(
                "the stop",
                later.stop_identified(&member, Duration::from_secs(10))
            )
            .await
            .unwrap(),
            IdentifiedStop::Stopped
        );
        within("the member's status", async {
            while !root.path().join("status").exists() {
                tokio::time::sleep(TICK).await;
            }
        })
        .await;
        let status = std::fs::read_to_string(root.path().join("status")).unwrap();
        let terminated = 128 + nix::sys::signal::Signal::SIGTERM as i32;
        assert_eq!(status.trim(), terminated.to_string());
        assert_eq!(
            later.observe(leader.pid).unwrap(),
            Some(leader.start.clone())
        );
        within("cleanup", owner.stop_identified(&leader, Duration::ZERO))
            .await
            .unwrap();
        within("admission", work.wait_idle()).await;
    }

    /// The second manager holds none of the children, as after a restart. What
    /// it may signal is a recorded start identity and the group that pid leads.
    #[tokio::test]
    async fn a_manager_that_lacks_the_child_stops_only_the_recorded_identity() {
        let mut root = tempfile::tempdir().unwrap();
        let work = Arc::new(SpawnWork::default());
        let cleanup = ReapOnFailure::new(&work, &mut root);
        let root = cleanup.root();
        let owner = LinuxHeldProcessManager::new(&fixture(), None, work.clone(), 3).unwrap();
        cleanup.watch(&owner);
        let later =
            LinuxHeldProcessManager::new(&fixture(), None, Arc::new(SpawnWork::default()), 1)
                .unwrap();
        // The second script and its own child ignore SIGTERM, which only the
        // kill of the whole group ends.
        let mut children = Vec::new();
        for script in [
            "exec /bin/sleep 120",
            "trap '' TERM; /bin/sleep 120 & echo $! > member.tmp; \
             /bin/mv member.tmp member; wait",
            "exec /bin/sleep 120",
        ] {
            let args = ["-c".into(), script.into()];
            let held = spawn(&owner, root.path(), "/bin/sh", &args, StdioMode::Ignore)
                .await
                .unwrap();
            let identity = held.identity().clone();
            children.push((identity, held.release().unwrap()));
        }
        let [polite, stubborn, bystander]: [_; 3] = children.try_into().ok().unwrap();
        within("the member's pid", async {
            while !root.path().join("member").exists() {
                tokio::time::sleep(TICK).await;
            }
        })
        .await;
        let member: u32 = std::fs::read_to_string(root.path().join("member"))
            .unwrap()
            .trim()
            .parse()
            .unwrap();
        assert!(later.observe(member).unwrap().is_some());

        let reused = ProcessIdentity {
            pid: polite.0.pid,
            start: ProcessStart::from_recorded("linux:another-boot:1").unwrap(),
        };
        assert_eq!(
            within(
                "a replaced pid",
                later.stop_identified(&reused, Duration::ZERO)
            )
            .await
            .unwrap(),
            IdentifiedStop::Replaced
        );
        assert_eq!(
            later.observe(polite.0.pid).unwrap(),
            Some(polite.0.start.clone())
        );

        for ((identity, child), grace, signal) in [
            (
                polite,
                Duration::from_secs(10),
                nix::sys::signal::Signal::SIGTERM,
            ),
            (
                stubborn,
                Duration::from_millis(50),
                nix::sys::signal::Signal::SIGKILL,
            ),
        ] {
            assert_eq!(
                within("the stop", later.stop_identified(&identity, grace))
                    .await
                    .unwrap(),
                IdentifiedStop::Stopped
            );
            let outcome = within("the owner's reap", child.exit.wait()).await;
            assert_eq!(outcome.signal, Some(signal as i32));
            assert_eq!(
                within("a repeat", later.stop_identified(&identity, grace))
                    .await
                    .unwrap(),
                IdentifiedStop::NotRunning
            );
        }
        within("the member's exit", async {
            while later.observe(member).unwrap().is_some() {
                tokio::time::sleep(TICK).await;
            }
        })
        .await;

        assert_eq!(
            later.observe(bystander.0.pid).unwrap(),
            Some(bystander.0.start.clone())
        );
        within(
            "cleanup",
            owner.stop_identified(&bystander.0, Duration::ZERO),
        )
        .await
        .unwrap();
        within("admission", work.wait_idle()).await;
    }

    #[tokio::test]
    async fn observation_preserves_owned_identity_after_opaque_comm_change() {
        use tokio::io::AsyncWriteExt;

        let mut root = tempfile::tempdir().unwrap();
        let work = Arc::new(SpawnWork::default());
        let cleanup = ReapOnFailure::new(&work, &mut root);
        let root = cleanup.root();
        let snapshot = EnvSnapshot {
            base: Vec::new(),
            forced: Vec::new(),
        };
        let manager =
            LinuxHeldProcessManager::new(&fixture(), Some(snapshot), work.clone(), 1).unwrap();
        cleanup.watch(&manager);
        let script = r#"import os,sys
os.write(1,b'A')
assert sys.stdin.buffer.read(1)==b'R'
with open('/proc/self/comm','wb') as comm:
    comm.write(b'opaque) \xff\n')
os.write(1,b'B')
sys.stdin.buffer.read(1)
"#;
        let args = ["-I".into(), "-S".into(), "-c".into(), script.into()];
        let held = spawn(
            &manager,
            root.path(),
            "/usr/bin/python3",
            &args,
            StdioMode::Pipe,
        )
        .await
        .unwrap();
        let identity = held.identity().clone();
        let mut child = held.release().unwrap();
        let mut input = child.stdin.take().unwrap();
        let mut output = child.stdout.take().unwrap();

        tokio::time::timeout(Duration::from_secs(5), async {
            assert_eq!(output.read_u8().await.unwrap(), b'A');
            assert_eq!(
                manager.observe(identity.pid).unwrap(),
                Some(identity.start.clone())
            );
            input.write_all(b"R").await.unwrap();
            assert_eq!(output.read_u8().await.unwrap(), b'B');
            assert_eq!(
                std::fs::read(format!("/proc/{}/comm", identity.pid)).unwrap(),
                b"opaque) \xff\n\n"
            );
            assert_eq!(
                manager.observe(identity.pid).unwrap(),
                Some(identity.start.clone())
            );
            assert_eq!(
                manager
                    .stop_identified(&identity, Duration::ZERO)
                    .await
                    .unwrap(),
                IdentifiedStop::Stopped
            );
            child.exit.wait().await;
            work.wait_idle().await;
        })
        .await
        .expect("owned fixture completes");
    }

    #[tokio::test]
    async fn stalled_hello_returns_error_after_definitive_reap_without_launch_or_admission() {
        let mut root = tempfile::tempdir().unwrap();
        let work = Arc::new(SpawnWork::default());
        let cleanup = ReapOnFailure::new(&work, &mut root);
        let root = cleanup.root();
        let mut manager = LinuxHeldProcessManager::new(&fixture(), None, work.clone(), 1).unwrap();
        cleanup.watch(&manager);
        manager.hooks = Arc::new(Hooks {
            delay: Duration::from_millis(1300),
            ..Default::default()
        });
        assert!(
            spawn(&manager, root.path(), "/bin/true", &[], StdioMode::Ignore)
                .await
                .is_err()
        );
        assert_eq!(manager.hooks.launches.load(Ordering::SeqCst), 0);
        assert_eq!(manager.hooks.reaped.lock().unwrap().unwrap().code, Some(22));
        assert!(
            manager
                .observe(manager.hooks.pid.load(Ordering::SeqCst))
                .unwrap()
                .is_none()
        );
        assert!(work.is_idle());
        assert_eq!(manager.slots.available_permits(), 1);
    }

    #[tokio::test]
    async fn drop_abort_and_shutdown_reap_before_returning_admission() {
        let mut root = tempfile::tempdir().unwrap();
        let work = Arc::new(SpawnWork::default());
        let cleanup = ReapOnFailure::new(&work, &mut root);
        let root = cleanup.root();
        let manager = LinuxHeldProcessManager::new(&fixture(), None, work.clone(), 1).unwrap();
        cleanup.watch(&manager);
        for abort in [false, true] {
            let held = spawn(&manager, root.path(), "/bin/true", &[], StdioMode::Ignore)
                .await
                .unwrap();
            let identity = held.identity().clone();
            assert!(
                spawn(&manager, root.path(), "/bin/true", &[], StdioMode::Ignore)
                    .await
                    .is_err()
            );
            if abort {
                held.abort().await.unwrap();
            } else {
                drop(held);
            }
            tokio::time::timeout(Duration::from_secs(3), work.wait_idle())
                .await
                .unwrap();
            assert!(manager.observe(identity.pid).unwrap().is_none());
            assert_eq!(manager.slots.available_permits(), 1);
        }
        let held = spawn(&manager, root.path(), "/bin/true", &[], StdioMode::Ignore)
            .await
            .unwrap();
        work.seal();
        assert!(held.release().is_err());
        tokio::time::timeout(Duration::from_secs(3), work.wait_idle())
            .await
            .unwrap();
        assert_eq!(manager.slots.available_permits(), 1);
        assert!(
            spawn(&manager, root.path(), "/bin/true", &[], StdioMode::Ignore)
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn long_failed_exec_stderr_is_drained_through_definitive_exit() {
        let mut root = tempfile::tempdir().unwrap();
        let work = Arc::new(SpawnWork::default());
        let cleanup = ReapOnFailure::new(&work, &mut root);
        let root = cleanup.root();
        let manager =
            LinuxHeldProcessManager::new(&fixture(), Some(EnvSnapshot::default()), work.clone(), 1)
                .unwrap();
        cleanup.watch(&manager);
        let program = format!("/missing/{}", "x".repeat(100_000));
        let held = spawn(&manager, root.path(), &program, &[], StdioMode::Ignore)
            .await
            .unwrap();
        let mut child = held.release().unwrap();
        let mut stderr = Vec::new();
        let mut stdout = Vec::new();
        let mut error = child.stderr.take().unwrap();
        let mut output = child.stdout.take().unwrap();
        let (er, out, exit) = tokio::time::timeout(Duration::from_secs(5), async {
            tokio::join!(
                error.read_to_end(&mut stderr),
                output.read_to_end(&mut stdout),
                child.exit.wait()
            )
        })
        .await
        .unwrap();
        er.unwrap();
        out.unwrap();
        assert_eq!(exit.code, Some(126));
        assert!(stderr.starts_with(format!("orch: cannot execute {program}: ").as_bytes()));
        assert!(stderr.ends_with(b"\n"));
        assert!(stderr.len() > 100_000);
        assert!(stdout.is_empty());
        work.wait_idle().await;
    }

    #[tokio::test]
    async fn descriptor_entry_survives_replacement_with_identity_environment_and_stdin() {
        use orch_core::workspace::WorkspaceDirectory;
        use tokio::io::AsyncWriteExt;
        let mut root = tempfile::tempdir().unwrap();
        let original = root.path().join("task");
        let moved = root.path().join("moved");
        let outside = root.path().join("outside");
        std::fs::create_dir(&original).unwrap();
        std::fs::create_dir(&outside).unwrap();
        std::fs::write(outside.join("canary"), b"untouched").unwrap();
        let outside_before = std::fs::metadata(outside.join("canary")).unwrap();
        let fingerprint = |m: &std::fs::Metadata| {
            serde_json::json!([
                m.dev(),
                m.ino(),
                m.len(),
                m.mode(),
                m.uid(),
                m.gid(),
                m.atime(),
                m.atime_nsec(),
                m.mtime(),
                m.mtime_nsec(),
                m.ctime(),
                m.ctime_nsec()
            ])
        };
        let descriptor = File::open(&original).unwrap();
        let metadata = descriptor.metadata().unwrap();
        let entry = WorkspaceDirectory::new(descriptor, {
            let original = original.clone();
            let moved = moved.clone();
            let outside = outside.clone();
            move |file| {
                let named = std::fs::symlink_metadata(&original).unwrap();
                let held = file.metadata().unwrap();
                assert_eq!((named.dev(), named.ino()), (held.dev(), held.ino()));
                std::fs::rename(&original, &moved).unwrap();
                std::os::unix::fs::symlink(&outside, &original).unwrap();
                Ok(())
            }
        });
        let work = Arc::new(SpawnWork::default());
        let cleanup = ReapOnFailure::new(&work, &mut root);
        let snapshot = EnvSnapshot {
            base: vec![
                ("PATH".into(), "/usr/bin:/bin".into()),
                ("API_TOKEN".into(), "secret".into()),
                ("VALUE".into(), "base".into()),
            ],
            forced: vec![("VALUE".into(), "forced".into())],
        };
        let manager =
            LinuxHeldProcessManager::new(&fixture(), Some(snapshot), work.clone(), 1).unwrap();
        cleanup.watch(&manager);
        let script = r#"import os,json,sys
fds=[]
for fd in os.listdir('/proc/self/fd'):
 if int(fd)>2:
  try: fds.append(os.readlink('/proc/self/fd/'+fd))
  except FileNotFoundError: pass
stat=open('/proc/self/stat').read().rsplit(') ',1)[1].split()
boot=open('/proc/sys/kernel/random/boot_id').read().strip()
cwd=os.stat('.')
print(json.dumps(dict(pid=os.getpid(),start='linux:'+boot+':'+stat[19],cwd=[cwd.st_dev,cwd.st_ino],fds=fds,env=dict(os.environ),stdin=sys.stdin.read(),exe=os.readlink('/proc/self/exe'))))
open('marker','w').write('one')"#;
        let args = vec!["-c".into(), script.into()];
        let held = manager
            .spawn_held(
                NoopSpawnAdmission.reserve().await,
                HeldSpawn {
                    command: "/usr/bin/python3",
                    args: &args,
                    entry: HeldEntry::Directory(&entry),
                    env: BTreeMap::from([("VALUE".into(), "overlay".into())]),
                    stdin: StdioMode::Pipe,
                    inherit_env: EnvInheritance::WithoutSecrets,
                },
            )
            .await
            .unwrap();
        let identity = held.identity().clone();
        assert!(
            std::fs::read(format!("/proc/{}/environ", identity.pid))
                .unwrap()
                .is_empty()
        );
        assert_eq!(
            std::fs::read(format!("/proc/{}/cmdline", identity.pid)).unwrap(),
            b"orch-held-bootstrap\0--orch-held-bootstrap-v1\0"
        );
        let setup_image = std::fs::metadata(format!("/proc/{}/exe", identity.pid)).unwrap();
        let pinned = manager.image.metadata().unwrap();
        assert_eq!(
            (setup_image.dev(), setup_image.ino()),
            (pinned.dev(), pinned.ino())
        );
        assert!(!moved.join("marker").exists());
        let mut child = held.release().unwrap();
        let mut input = child.stdin.take().unwrap();
        input.write_all(b"only agent stdin").await.unwrap();
        drop(input);
        let mut output = String::new();
        child
            .stdout
            .take()
            .unwrap()
            .read_to_string(&mut output)
            .await
            .unwrap();
        assert!(child.exit.wait().await.success());
        let value: serde_json::Value = serde_json::from_str(&output).unwrap();
        assert_eq!(value["pid"], identity.pid);
        assert_eq!(value["start"], identity.start.as_str());
        assert_eq!(
            value["cwd"],
            serde_json::json!([metadata.dev(), metadata.ino()])
        );
        assert_eq!(value["fds"], serde_json::json!([]));
        assert_eq!(value["stdin"], "only agent stdin");
        assert_eq!(value["env"]["VALUE"], "forced");
        assert!(value["env"].get("API_TOKEN").is_none());
        assert!(value["exe"].as_str().unwrap().contains("python"));
        assert_eq!(std::fs::read(moved.join("marker")).unwrap(), b"one");
        assert!(!outside.join("marker").exists());
        assert_eq!(
            fingerprint(&outside_before),
            fingerprint(&std::fs::metadata(outside.join("canary")).unwrap())
        );
        assert_eq!(std::fs::read(outside.join("canary")).unwrap(), b"untouched");
        work.wait_idle().await;
    }

    #[tokio::test]
    async fn cancellation_during_outstanding_setup_keeps_charge_until_reap() {
        let mut root = tempfile::tempdir().unwrap();
        let work = Arc::new(SpawnWork::default());
        let cleanup = ReapOnFailure::new(&work, &mut root);
        let root = cleanup.root();
        let mut manager = LinuxHeldProcessManager::new(&fixture(), None, work.clone(), 1).unwrap();
        cleanup.watch(&manager);
        manager.hooks = Arc::new(Hooks {
            delay: Duration::from_millis(1300),
            ..Default::default()
        });
        let manager = Arc::new(manager);
        let task = tokio::spawn({
            let manager = manager.clone();
            let path = root.path().to_owned();
            async move { spawn(&manager, &path, "/bin/true", &[], StdioMode::Ignore).await }
        });
        tokio::time::timeout(Duration::from_secs(3), async {
            while manager.hooks.pid.load(Ordering::SeqCst) == 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        task.abort();
        assert!(matches!(task.await, Err(error) if error.is_cancelled()));
        tokio::time::timeout(Duration::from_millis(800), work.wait_idle())
            .await
            .unwrap();
        assert_eq!(manager.slots.available_permits(), 1);
        assert!(manager.hooks.reaped.lock().unwrap().is_some());
        assert_eq!(manager.hooks.launches.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn held_output_refuses_release_and_reaps_and_identity_stop_refuses_reuse() {
        let mut root = tempfile::tempdir().unwrap();
        let work = Arc::new(SpawnWork::default());
        let cleanup = ReapOnFailure::new(&work, &mut root);
        let root = cleanup.root();
        let manager = LinuxHeldProcessManager::new(&fixture(), None, work.clone(), 1).unwrap();
        cleanup.watch(&manager);
        let held = spawn(&manager, root.path(), "/bin/true", &[], StdioMode::Ignore)
            .await
            .unwrap();
        let identity = held.identity().clone();
        let mut injected = std::fs::OpenOptions::new()
            .write(true)
            .open(format!("/proc/{}/fd/1", identity.pid))
            .unwrap();
        injected.write_all(b"unexpected").unwrap();
        drop(injected);
        assert!(held.release().is_err());
        tokio::time::timeout(Duration::from_secs(3), work.wait_idle())
            .await
            .unwrap();
        assert!(manager.observe(identity.pid).unwrap().is_none());
        let held = spawn(&manager, root.path(), "/bin/true", &[], StdioMode::Ignore)
            .await
            .unwrap();
        let identity = held.identity().clone();
        let wrong = ProcessIdentity {
            pid: identity.pid,
            start: ProcessStart::from_recorded("wrong-boot").unwrap(),
        };
        assert_eq!(
            manager
                .stop_identified(&wrong, Duration::ZERO)
                .await
                .unwrap(),
            IdentifiedStop::Replaced
        );
        assert!(manager.observe(identity.pid).unwrap().is_some());
        assert_eq!(
            manager
                .stop_identified(&identity, Duration::ZERO)
                .await
                .unwrap(),
            IdentifiedStop::Stopped
        );
        assert!(held.release().is_err());
    }
    #[tokio::test]
    async fn native_release_at_deadline_sends_no_frame_and_reaps_original() {
        let mut root = tempfile::tempdir().unwrap();
        let work = Arc::new(SpawnWork::default());
        let cleanup = ReapOnFailure::new(&work, &mut root);
        let manager = LinuxHeldProcessManager::new(&fixture(), None, work.clone(), 1).unwrap();
        cleanup.watch(&manager);
        let held = spawn(
            &manager,
            cleanup.root().path(),
            "/bin/true",
            &[],
            StdioMode::Ignore,
        )
        .await
        .unwrap();
        let identity = held.identity().clone();

        tokio::time::pause();
        let deadline = tokio::time::Instant::now();
        let result = with_release_deadline(deadline, || held.release());
        tokio::time::resume();

        assert_eq!(
            result.err().unwrap().to_string(),
            "supervised lease renewal deadline elapsed"
        );
        assert!(manager.reap_faults().release_frames().is_empty());
        tokio::time::timeout(Duration::from_secs(3), work.wait_idle())
            .await
            .unwrap();
        assert!(manager.observe(identity.pid).unwrap().is_none());
    }

    #[tokio::test]
    async fn native_parent_fixture() {
        let Some(root) = std::env::var_os("ORCH_HELD_FIXTURE_ROOT") else {
            return;
        };
        let root = std::path::PathBuf::from(root);
        let phase = std::env::var("ORCH_HELD_FIXTURE_PHASE").unwrap();
        let work = Arc::new(SpawnWork::default());
        let cleanup = ReapOnFailure::unrooted(&work);
        let mut manager = LinuxHeldProcessManager::new(&fixture(), None, work, 1).unwrap();
        cleanup.watch(&manager);
        manager.hooks = Arc::new(Hooks {
            keep_duplicate: true,
            // The setup barrier stays open until the controller kills this parent.
            // A short delay would let a loaded host finish setup first and turn
            // the setup case into the held case without any assertion noticing.
            delay: if phase == "setup" {
                Duration::from_secs(PARENT_LOSS_OUTER_SECS)
            } else {
                Duration::ZERO
            },
            ..Default::default()
        });
        let manager = Arc::new(manager);
        let task = tokio::spawn({
            let manager = manager.clone();
            let root = root.clone();
            async move {
                spawn(
                    &manager,
                    &root,
                    "/bin/sh",
                    &["-c".into(), "printf unauthorized > marker".into()],
                    StdioMode::Ignore,
                )
                .await
                .unwrap()
            }
        });
        let held = if phase == "setup" {
            // The signal is the published child pid. The bound only keeps a hung
            // fixture from living forever; it is never a measurement.
            tokio::time::timeout(Duration::from_secs(PARENT_LOSS_OUTER_SECS), async {
                while manager.hooks.pid.load(Ordering::SeqCst) == 0 {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap();
            None
        } else {
            Some(task.await.unwrap())
        };
        let duplicate = manager.hooks.duplicate.lock().unwrap().take().unwrap();
        let mut holder = Command::new("/bin/sleep")
            .arg(PARENT_LOSS_OUTER_SECS.to_string())
            .stdin(Stdio::from(duplicate))
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .process_group(0)
            .spawn()
            .unwrap();
        let record = serde_json::json!({"parent":std::process::id(),"child":manager.hooks.pid.load(Ordering::SeqCst),"holder":holder.id(),"phase":phase});
        if phase == "recorded" {
            std::fs::write(
                root.join("synthetic-receipt"),
                b"receipt barrier only; no storage claim",
            )
            .unwrap();
        }
        std::fs::write(root.join("state.tmp"), record.to_string()).unwrap();
        std::fs::rename(root.join("state.tmp"), root.join("state.json")).unwrap();
        // The controller kills this fixture parent. Even failure is bounded.
        tokio::time::sleep(Duration::from_secs(PARENT_LOSS_OUTER_SECS)).await;
        drop(held);
        let _ = holder.kill();
        let _ = holder.wait();
    }

    /// Upper bound, in seconds, on every wait in the parent-loss witness and on
    /// the lifetime of its fixture processes. It is a hang guard only: each wait
    /// ends on an observable condition (state file published, child reaped), and
    /// the assertions check what happened, never how long it took.
    const PARENT_LOSS_OUTER_SECS: u64 = 120;

    /// Signals and ordering: the fixture parent publishes `state.json` only after
    /// it holds the duplicate writer and has recorded the child pid (setup phase:
    /// the setup barrier is still open; held and recorded phases: the barriers
    /// have returned). The controller waits for that file, kills the parent, then
    /// waits for the adopted child to be reaped (its exit status is the proof),
    /// and only then checks the duplicate writer is alive and no marker exists.
    #[test]
    fn native_parent_loss_reaps_with_duplicate_writer_during_setup_and_held_barriers() {
        let root = tempfile::tempdir().unwrap();
        let script = r#"import ctypes,json,os,signal,subprocess,sys,time
assert ctypes.CDLL(None,use_errno=True).prctl(36,1,0,0,0)==0
exe,base,outer=sys.argv[1:]
outer=float(outer)
for phase in ['setup','held','recorded']:
 path=os.path.join(base,phase);os.mkdir(path)
 env=dict(ORCH_HELD_FIXTURE_ROOT=path,ORCH_HELD_FIXTURE_PHASE=phase,TMPDIR=path)
 parent=subprocess.Popen([exe,'--exact','process::held::tests::native_parent_fixture','--nocapture'],env=env,stdout=subprocess.PIPE,stderr=subprocess.PIPE)
 record=None
 try:
  end=time.monotonic()+outer
  while not os.path.exists(os.path.join(path,'state.json')):
   assert parent.poll() is None, ('fixture parent exited before publishing state',phase,parent.poll())
   assert time.monotonic()<end, ('fixture setup timed out',phase,parent.poll())
   time.sleep(.005)
  record=json.load(open(os.path.join(path,'state.json')))
  parent.kill();parent.communicate(timeout=outer)
  end=time.monotonic()+outer;status=None
  while True:
   pid,status=os.waitpid(record['child'],os.WNOHANG)
   if pid or time.monotonic()>=end: break
   time.sleep(.005)
  assert pid==record['child'], ('not definitively reaped',phase)
  assert os.WIFEXITED(status) and os.WEXITSTATUS(status) in [22,23],status
  assert os.waitpid(record['holder'],os.WNOHANG)==(0,0), ('duplicate writer exited',phase)
  assert not os.path.exists(os.path.join(path,'marker'))
  assert os.path.exists(os.path.join(path,'synthetic-receipt')) == (phase=='recorded')
  print(phase,'definitive_reap',os.WEXITSTATUS(status),'holder_alive','no_marker',flush=True)
 finally:
  if parent.poll() is None: parent.kill();parent.communicate(timeout=3)
  if record:
   # These adopted children remain unreaped until this fixture waits them.
   for key in ['child','holder']:
    try:
     pid,status=os.waitpid(record[key],os.WNOHANG)
     if pid==0:
      os.kill(record[key],signal.SIGKILL);os.waitpid(record[key],0)
    except ChildProcessError: pass
"#;
        let output = Command::new("/usr/bin/python3")
            .args(["-I", "-S", "-c", script])
            .arg(std::env::current_exe().unwrap())
            .arg(root.path())
            .arg(PARENT_LOSS_OUTER_SECS.to_string())
            .env_clear()
            .current_dir(root.path())
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}\n{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        let text = String::from_utf8(output.stdout).unwrap();
        assert_eq!(
            text.lines()
                .filter(|line| line.contains("definitive_reap"))
                .count(),
            3
        );
    }

    #[tokio::test]
    async fn workspace_failures_keep_their_category_and_reap_after_readiness() {
        let mut root = tempfile::tempdir().unwrap();
        let work = Arc::new(SpawnWork::default());
        let cleanup = ReapOnFailure::new(&work, &mut root);
        let root = cleanup.root();
        let mut manager = LinuxHeldProcessManager::new(&fixture(), None, work.clone(), 1).unwrap();
        cleanup.watch(&manager);
        let file = root.path().join("file");
        std::fs::write(&file, b"not a directory").unwrap();
        let error = match spawn(&manager, &file, "/bin/true", &[], StdioMode::Ignore).await {
            Err(error) => error,
            Ok(_) => panic!("accepted non-directory"),
        };
        assert!(matches!(
            error,
            Error::Domain(orch_domain::DomainError::Workspace { .. })
        ));
        assert_eq!(manager.hooks.pid.load(Ordering::SeqCst), 0);
        manager.hooks = Arc::new(Hooks {
            wrong_cwd: true,
            ..Default::default()
        });
        let error = match spawn(&manager, root.path(), "/bin/true", &[], StdioMode::Ignore).await {
            Err(error) => error,
            Ok(_) => panic!("accepted wrong cwd"),
        };
        assert!(matches!(
            error,
            Error::Domain(orch_domain::DomainError::Workspace { .. })
        ));
        assert_eq!(manager.hooks.launches.load(Ordering::SeqCst), 0);
        assert!(manager.hooks.reaped.lock().unwrap().is_some());
        assert!(work.is_idle());
        assert_eq!(manager.slots.available_permits(), 1);
    }

    #[tokio::test]
    async fn inconclusive_wait_is_never_stopped_and_keeps_admission_until_definitive_wait() {
        let mut root = tempfile::tempdir().unwrap();
        let work = Arc::new(SpawnWork::default());
        let cleanup = ReapOnFailure::new(&work, &mut root);
        let root = cleanup.root();
        let manager = LinuxHeldProcessManager::new(&fixture(), None, work.clone(), 1).unwrap();
        cleanup.watch(&manager);
        let held = spawn(&manager, root.path(), "/bin/true", &[], StdioMode::Ignore)
            .await
            .unwrap();
        let identity = held.identity().clone();
        manager.reap_faults().inject_inconclusive_wait();
        assert!(
            tokio::time::timeout(
                Duration::from_secs(3),
                manager.stop_identified(&identity, Duration::ZERO)
            )
            .await
            .unwrap()
            .is_err()
        );
        assert!(manager.reap_faults().inconclusive_wait_seen());
        assert!(
            manager
                .stop_identified(&identity, Duration::ZERO)
                .await
                .is_err()
        );
        assert!(!work.is_idle());
        assert_eq!(manager.slots.available_permits(), 0);
        assert!(
            manager
                .children
                .lock()
                .unwrap()
                .get(&identity)
                .and_then(Weak::upgrade)
                .is_some()
        );
        manager.reap_faults().resume_reap();
        tokio::time::timeout(Duration::from_secs(3), work.wait_idle())
            .await
            .unwrap();
        assert_eq!(manager.slots.available_permits(), 1);
        drop(held);
    }
    /// A released, disposable child that sleeps for a bounded time, with the
    /// guard that retains its native reaper and the manager's admission.
    async fn released_sleeper(
        manager: &LinuxHeldProcessManager,
        root: &Path,
        script: &str,
    ) -> (ReleasedChildGuard, orch_core::process::SpawnedChild) {
        let held = spawn(
            manager,
            root,
            "/bin/sh",
            &["-c".into(), script.into()],
            StdioMode::Ignore,
        )
        .await
        .unwrap();
        let guard = manager.retain_child(held.identity()).unwrap();
        let child = held.release().unwrap();
        (guard, child)
    }

    async fn until(what: &str, mut done: impl FnMut() -> bool) {
        let end = Instant::now() + Duration::from_secs(10);
        while !done() {
            assert!(Instant::now() < end, "bounded wait for {what}");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    #[tokio::test]
    async fn a_normal_exit_is_proved_for_its_own_child_only_after_admission_returns() {
        let mut root = tempfile::tempdir().unwrap();
        let work = Arc::new(SpawnWork::default());
        let cleanup = ReapOnFailure::new(&work, &mut root);
        let root = cleanup.root();
        let manager = LinuxHeldProcessManager::new(&fixture(), None, work.clone(), 2).unwrap();
        cleanup.watch(&manager);
        let (guard, child) = released_sleeper(&manager, root.path(), "exit 3").await;
        let (other, other_child) = released_sleeper(&manager, root.path(), "exec sleep 20").await;
        let proof = guard.completion().unwrap();
        let sibling = other.completion().unwrap();
        assert_eq!(proof.identity().pid, child.pid);
        assert_ne!(proof.identity(), sibling.identity());
        let outcome = tokio::time::timeout(Duration::from_secs(10), child.exit.wait())
            .await
            .unwrap();
        assert_eq!(outcome.code, Some(3));
        // An affirmed advisory outcome is never seen without the proof, which
        // is published first, and the two say the same thing here.
        assert_eq!(proof.state(), Completion::Reaped(outcome));
        assert_eq!(
            within("the proof", proof.wait_within(Duration::from_secs(30))).await,
            Completion::Reaped(outcome)
        );
        // Admission came back before the proof: one slot is free again, the
        // other child still holds its own.
        assert_eq!(manager.slots.available_permits(), 1);
        assert!(!work.is_idle());
        assert!(manager.observe(proof.identity().pid).unwrap().is_none());
        // Another child never proves this one, nor this one that child.
        assert_eq!(sibling.state(), Completion::Pending);
        assert_eq!(
            other_child.exit.state(),
            orch_core::process::ExitState::Pending
        );
        let stopped = tokio::time::timeout(Duration::from_secs(10), other.prove_reap())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(stopped.signal, Some(9));
        assert_eq!(sibling.state(), Completion::Reaped(stopped));
        assert_eq!(proof.state(), Completion::Reaped(outcome));
        within("admission to return", work.wait_idle()).await;
        assert_eq!(manager.slots.available_permits(), 2);
        drop(guard);
    }

    #[tokio::test]
    async fn an_inconclusive_wait_leaves_the_advisory_empty_and_the_proof_pending_until_reaped() {
        let mut root = tempfile::tempdir().unwrap();
        let work = Arc::new(SpawnWork::default());
        let cleanup = ReapOnFailure::new(&work, &mut root);
        let root = cleanup.root();
        let manager = LinuxHeldProcessManager::new(&fixture(), None, work.clone(), 1).unwrap();
        cleanup.watch(&manager);
        let faults = manager.reap_faults();
        let _release = ReleaseOnFailure(faults.clone());
        let (guard, child) = released_sleeper(&manager, root.path(), "exec sleep 20").await;
        let proof = guard.completion().unwrap();
        faults.inject_inconclusive_wait();
        // A bounded wait for the proof elapses: that is not an error, not a
        // proof, and it leaves custody with the caller.
        let first = tokio::time::timeout(Duration::from_millis(400), guard.prove_reap()).await;
        assert!(first.is_err(), "no proof while the wait stays inconclusive");
        until("the inconclusive observation", || {
            faults.inconclusive_wait_seen()
        })
        .await;
        // First outcome wins (ADR 0030): the advisory signal stays empty for
        // good, and says nothing about the child.
        assert_eq!(child.exit.try_get(), Some(ExitOutcome::default()));
        assert_eq!(proof.state(), Completion::Pending);
        assert_eq!(
            proof.wait_within(Duration::from_millis(200)).await,
            Completion::Pending
        );
        assert!(!work.is_idle());
        assert_eq!(manager.slots.available_permits(), 0);
        faults.resume_reap();
        // The same guard, asked again, gets the proof of the original child.
        let outcome = tokio::time::timeout(Duration::from_secs(10), guard.prove_reap())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(outcome.signal, Some(9));
        assert_eq!(proof.state(), Completion::Reaped(outcome));
        assert_eq!(child.exit.try_get(), Some(ExitOutcome::default()));
        within("admission to return", work.wait_idle()).await;
        assert_eq!(manager.slots.available_permits(), 1);
    }

    #[tokio::test]
    async fn a_dropped_advisory_notifier_does_not_hide_the_definitive_proof() {
        let mut root = tempfile::tempdir().unwrap();
        let work = Arc::new(SpawnWork::default());
        let cleanup = ReapOnFailure::new(&work, &mut root);
        let root = cleanup.root();
        let manager = LinuxHeldProcessManager::new(&fixture(), None, work.clone(), 1).unwrap();
        cleanup.watch(&manager);
        let faults = manager.reap_faults();
        let _release = ReleaseOnFailure(faults.clone());
        faults.drop_advisory_notifier();
        let (guard, child) = released_sleeper(&manager, root.path(), "exec sleep 20").await;
        let proof = guard.completion().unwrap();
        let outcome = within("the proof", guard.prove_reap()).await.unwrap();
        assert_eq!(outcome.signal, Some(9));
        assert_eq!(proof.state(), Completion::Reaped(outcome));
        // The proof is published before the reaper drops the advisory notifier,
        // so the proof alone says nothing yet about the advisory signal. Wait
        // for its empty answer first: that is the notifier dropping, and a
        // nonempty answer would be an advisory outcome nobody injected.
        assert_eq!(
            within("the advisory notifier to drop", child.exit.wait()).await,
            ExitOutcome::default()
        );
        // The advisory signal lost its notifier without an outcome: it reads
        // as empty, which no caller may take for an exit or for its absence.
        assert_eq!(child.exit.state(), orch_core::process::ExitState::Lost);
        within("admission to return", work.wait_idle()).await;
        assert_eq!(manager.slots.available_permits(), 1);
    }

    /// The native order, separate from the injected early loss below: the
    /// reaper's `BeforeProof` barrier holds the proof and the advisory
    /// notifier together, so an armed native drop has not happened at the
    /// barrier. The advisory is still pending and only drops after the proof.
    #[tokio::test]
    async fn a_native_dropped_advisory_is_still_pending_while_the_proof_is_withheld() {
        let mut root = tempfile::tempdir().unwrap();
        let work = Arc::new(SpawnWork::default());
        let cleanup = ReapOnFailure::new(&work, &mut root);
        let root = cleanup.root();
        let manager = LinuxHeldProcessManager::new(&fixture(), None, work.clone(), 1).unwrap();
        cleanup.watch(&manager);
        let faults = manager.reap_faults();
        let _release = ReleaseOnFailure(faults.clone());
        faults.drop_advisory_notifier();
        let (guard, child) = released_sleeper(&manager, root.path(), "exec sleep 20").await;
        let proof = guard.completion().unwrap();
        stopped_at(&faults, &guard, SettleStage::BeforeProof).await;
        assert_eq!(proof.state(), Completion::Pending);
        assert_eq!(child.exit.state(), orch_core::process::ExitState::Pending);
        assert!(faults.advisory_dropped_before_proof().is_empty());
        faults.resume_reap();
        let outcome = within("the proof", guard.prove_reap()).await.unwrap();
        assert_eq!(proof.state(), Completion::Reaped(outcome));
        assert_eq!(
            within("the advisory notifier to drop", child.exit.wait()).await,
            ExitOutcome::default()
        );
        assert_eq!(child.exit.state(), orch_core::process::ExitState::Lost);
        assert!(faults.advisory_dropped_before_proof().is_empty());
        within("admission to return", work.wait_idle()).await;
    }

    /// Injected early loss, labelled apart from the native order: the advisory
    /// notifier is gone while the same child's proof is still withheld at
    /// `BeforeProof`, and the exact identity is recorded for it. Nothing is
    /// signalled by the observation, and the proof still arrives for that
    /// child after the barrier is released.
    #[tokio::test]
    async fn an_injected_early_dropped_advisory_is_lost_while_the_proof_is_withheld() {
        let mut root = tempfile::tempdir().unwrap();
        let work = Arc::new(SpawnWork::default());
        let cleanup = ReapOnFailure::new(&work, &mut root);
        let root = cleanup.root();
        let manager = LinuxHeldProcessManager::new(&fixture(), None, work.clone(), 1).unwrap();
        cleanup.watch(&manager);
        let faults = manager.reap_faults();
        let _release = ReleaseOnFailure(faults.clone());
        faults.drop_advisory_notifier_before_proof();
        let (guard, child) = released_sleeper(&manager, root.path(), "exec sleep 20").await;
        let proof = guard.completion().unwrap();
        let identity = proof.identity().clone();
        stopped_at(&faults, &guard, SettleStage::BeforeProof).await;
        assert_eq!(child.exit.state(), orch_core::process::ExitState::Lost);
        assert_eq!(child.exit.try_get(), None);
        assert_eq!(proof.state(), Completion::Pending);
        assert_eq!(
            proof.wait_within(Duration::from_millis(200)).await,
            Completion::Pending
        );
        assert_eq!(
            faults.advisory_dropped_before_proof(),
            vec![identity.clone()]
        );
        assert_eq!(faults.unproved(), vec![identity.clone()]);
        let sent = faults.signals_sent();
        faults.resume_reap();
        let outcome = within("the proof", guard.prove_reap()).await.unwrap();
        assert_eq!(outcome.signal, Some(9));
        assert_eq!(proof.state(), Completion::Reaped(outcome));
        assert_eq!(faults.signals_sent(), sent);
        assert_eq!(child.exit.state(), orch_core::process::ExitState::Lost);
        assert_eq!(faults.unproved(), Vec::<ProcessIdentity>::new());
        assert_eq!(faults.advisory_dropped_before_proof(), vec![identity]);
        within("admission to return", work.wait_idle()).await;
    }

    /// The consuming abort through the original child's capability with the
    /// advisory already lost and the proof withheld: it answers at once, typed
    /// and unresolved, for that exact child, without a second signal; the same
    /// capability then gets the original child's proof after release.
    #[tokio::test]
    async fn an_early_lost_advisory_with_the_proof_withheld_returns_unresolved_and_keeps_the_child()
    {
        let mut root = tempfile::tempdir().unwrap();
        let work = Arc::new(SpawnWork::default());
        let cleanup = ReapOnFailure::new(&work, &mut root);
        let root = cleanup.root();
        let manager = LinuxHeldProcessManager::new(&fixture(), None, work.clone(), 1)
            .unwrap()
            .with_reap_return(Duration::from_secs(8));
        cleanup.watch(&manager);
        let faults = manager.reap_faults();
        let _release = ReleaseOnFailure(faults.clone());
        faults.drop_advisory_notifier_before_proof();
        faults.pause_settle(SettleStage::BeforeProof);
        let held = spawn(
            &manager,
            root.path(),
            "/bin/sh",
            &["-c".into(), "exec sleep 20".into()],
            StdioMode::Ignore,
        )
        .await
        .unwrap();
        let identity = held.identity().clone();
        let started = Instant::now();
        let error = within("the abort with a lost advisory", held.abort())
            .await
            .unwrap_err();
        assert!(
            started.elapsed() < Duration::from_secs(6),
            "a lost advisory does not wait for the bound"
        );
        let unresolved = ReapUnresolved::of(&error).expect("typed unresolved");
        assert_eq!(unresolved.state, Completion::Pending);
        assert_eq!(unresolved.identity, identity);
        assert_eq!(faults.settle_paused_at(), Some(SettleStage::BeforeProof));
        assert_eq!(
            faults.advisory_dropped_before_proof(),
            vec![identity.clone()]
        );
        assert_eq!(faults.unproved(), vec![identity.clone()]);
        let sent = faults.signals_sent();
        faults.resume_reap();
        let outcome = within(
            "the proof",
            unresolved.prove_within(Duration::from_secs(10)),
        )
        .await
        .expect("the same child is proved reaped after the consuming return");
        assert!(outcome.is_affirmed());
        assert_eq!(faults.signals_sent(), sent);
        assert_eq!(faults.unproved(), Vec::<ProcessIdentity>::new());
        work.wait_idle().await;
    }

    #[tokio::test]
    async fn absence_a_timeout_and_a_replacement_child_are_never_proof() {
        let mut root = tempfile::tempdir().unwrap();
        let work = Arc::new(SpawnWork::default());
        let cleanup = ReapOnFailure::new(&work, &mut root);
        let root = cleanup.root();
        let manager = LinuxHeldProcessManager::new(&fixture(), None, work.clone(), 2).unwrap();
        cleanup.watch(&manager);
        let faults = manager.reap_faults();
        let _release = ReleaseOnFailure(faults.clone());
        let (guard, _child) = released_sleeper(&manager, root.path(), "exec sleep 20").await;
        let proof = guard.completion().unwrap();
        faults.inject_inconclusive_wait();
        let _ = tokio::time::timeout(Duration::from_millis(100), guard.prove_reap()).await;
        until("the inconclusive observation", || {
            faults.inconclusive_wait_seen()
        })
        .await;
        // The kernel already reaped the child for the reaper's own wait, so the
        // number is absent. The proof is withheld all the same.
        assert!(manager.observe(proof.identity().pid).unwrap().is_none());
        assert_eq!(proof.state(), Completion::Pending);
        assert_eq!(
            proof.wait_within(Duration::from_millis(300)).await,
            Completion::Pending
        );
        // A replacement child that settles normally proves itself only.
        let (next, _next_child) = released_sleeper(&manager, root.path(), "exit 0").await;
        let replacement = next.completion().unwrap();
        let settled = replacement.wait_within(Duration::from_secs(10)).await;
        assert!(matches!(settled, Completion::Reaped(_)));
        assert_ne!(replacement.identity(), proof.identity());
        assert_eq!(proof.state(), Completion::Pending);
        assert!(!work.is_idle());
        faults.resume_reap();
        assert!(matches!(
            proof.wait_within(Duration::from_secs(10)).await,
            Completion::Reaped(_)
        ));
        drop(next);
    }

    #[tokio::test]
    async fn a_guard_whose_reaper_ended_without_proof_refuses_and_is_never_a_reap() {
        let pid = std::process::id();
        let identity = ProcessIdentity {
            pid,
            start: kernel_start(pid).unwrap().unwrap(),
        };
        let (_notify, exit) = ExitSignal::channel();
        // The reaper's end of the evidence is gone and published nothing.
        let (sender, completion) = watch::channel(Completion::Pending);
        drop(sender);
        let control = Arc::new(Control {
            transition: Mutex::new(()),
            stop: Mutex::new(None),
            signal: Mutex::new(None),
            signal_closed: AtomicBool::new(false),
            aborted: AtomicBool::new(false),
            released: AtomicBool::new(true),
            reaped: AtomicBool::new(false),
            exit,
            completion,
            identity: Mutex::new(Some(identity.clone())),
            reap_return: Duration::from_millis(200),
            shutdown: Arc::default(),
            signalled_by_shutdown: Arc::default(),
            unresolved: AtomicBool::new(false),
        });
        let guard = ReleasedChildGuard {
            control: Some(control.clone()),
            identity,
        };
        assert_eq!(guard.completion().unwrap().state(), Completion::Lost);
        // The advisory sender above stays open on purpose: a refusal that
        // waited for the advisory outcome would hang, so each form is bounded
        // and must answer with the typed refusal.
        let expected = guard.identity.clone();
        let lost = |error: Error| {
            let unresolved = ReapUnresolved::of(&error)
                .unwrap_or_else(|| panic!("an untyped refusal: {error}"))
                .clone();
            assert_eq!(unresolved.state, Completion::Lost);
            assert_eq!(unresolved.identity, expected);
        };
        lost(
            within("a lost reaper to refuse prove_reap", guard.prove_reap())
                .await
                .unwrap_err(),
        );
        // The request to stop was still made, and the guard still holds its
        // custody for the caller to keep or retry.
        assert!(control.aborted.load(Ordering::SeqCst));
        lost(
            within("a lost reaper to refuse prove_reap_within", {
                guard.prove_reap_within(Duration::from_secs(5))
            })
            .await
            .unwrap_err(),
        );
        lost(
            within("a lost reaper to refuse abort", guard.abort())
                .await
                .unwrap_err(),
        );
    }

    #[tokio::test]
    async fn a_reaper_that_ends_without_proof_is_lost_never_reaped() {
        let pid = std::process::id();
        let identity = ProcessIdentity {
            pid,
            start: kernel_start(pid).unwrap().unwrap(),
        };
        let (sender, receiver) = watch::channel(Completion::Pending);
        let proof = OriginalCompletion {
            identity: identity.clone(),
            rx: receiver,
            signalled_by_shutdown: Arc::default(),
        };
        assert_eq!(proof.state(), Completion::Pending);
        drop(sender);
        assert_eq!(proof.state(), Completion::Lost);
        assert_eq!(
            within("a closed proof", proof.wait_within(Duration::from_secs(30))).await,
            Completion::Lost
        );
        // Proof published and the reaper gone before the read is still proof.
        let (sender, receiver) = watch::channel(Completion::Pending);
        let proof = OriginalCompletion {
            identity,
            rx: receiver,
            signalled_by_shutdown: Arc::default(),
        };
        let outcome = ExitOutcome {
            code: Some(0),
            signal: None,
        };
        sender.send_replace(Completion::Reaped(outcome));
        drop(sender);
        assert_eq!(proof.state(), Completion::Reaped(outcome));
        assert_eq!(
            within(
                "a published proof",
                proof.wait_within(Duration::from_secs(30))
            )
            .await,
            Completion::Reaped(outcome)
        );
    }

    /// Make the reaper's final publication stop at `stage`, then start the
    /// child's stop and wait until the reaper is there.
    async fn stopped_at(faults: &ReapFaults, guard: &ReleasedChildGuard, stage: SettleStage) {
        faults.pause_settle(stage);
        let _ = tokio::time::timeout(Duration::from_millis(50), guard.prove_reap()).await;
        until("the reaper to reach the settle stage", || {
            faults.settle_paused_at() == Some(stage)
        })
        .await;
    }

    #[tokio::test]
    async fn admission_is_returned_before_the_proof_is_published() {
        let mut root = tempfile::tempdir().unwrap();
        let work = Arc::new(SpawnWork::default());
        let cleanup = ReapOnFailure::new(&work, &mut root);
        let root = cleanup.root();
        let manager = LinuxHeldProcessManager::new(&fixture(), None, work.clone(), 1).unwrap();
        cleanup.watch(&manager);
        let faults = manager.reap_faults();
        let _release = ReleaseOnFailure(faults.clone());
        let (guard, child) = released_sleeper(&manager, root.path(), "exec sleep 20").await;
        let proof = guard.completion().unwrap();
        stopped_at(&faults, &guard, SettleStage::BeforeProof).await;
        // Stopped exactly between returning admission and publishing anything:
        // the slot and the work lease are back, and neither the proof nor the
        // advisory outcome exists yet.
        assert_eq!(manager.slots.available_permits(), 1);
        assert!(work.is_idle());
        assert_eq!(proof.state(), Completion::Pending);
        assert_eq!(child.exit.try_get(), None);
        let identified = manager.stop_identified(&proof.identity, Duration::ZERO);
        tokio::pin!(identified);
        assert!(futures::poll!(&mut identified).is_pending());
        faults.resume_reap();
        assert_eq!(
            within("identified stop proof", identified)
                .await
                .expect("identified stop completes with its original reap"),
            IdentifiedStop::Stopped
        );
        let outcome = within("the proof", guard.prove_reap()).await.unwrap();
        assert_eq!(proof.state(), Completion::Reaped(outcome));
        assert_eq!(within("the advisory", child.exit.wait()).await, outcome);
    }

    #[tokio::test]
    async fn the_proof_is_published_before_the_advisory_outcome() {
        let mut root = tempfile::tempdir().unwrap();
        let work = Arc::new(SpawnWork::default());
        let cleanup = ReapOnFailure::new(&work, &mut root);
        let root = cleanup.root();
        let manager = LinuxHeldProcessManager::new(&fixture(), None, work.clone(), 1).unwrap();
        cleanup.watch(&manager);
        let faults = manager.reap_faults();
        let _release = ReleaseOnFailure(faults.clone());
        let (guard, child) = released_sleeper(&manager, root.path(), "exec sleep 20").await;
        let proof = guard.completion().unwrap();
        stopped_at(&faults, &guard, SettleStage::AfterProof).await;
        // Stopped exactly between the two publications: the proof is there and
        // the advisory outcome is not, so an affirmed advisory outcome is never
        // seen without the proof behind it.
        let Completion::Reaped(outcome) = proof.state() else {
            panic!("the proof must be published first, got {:?}", proof.state())
        };
        assert_eq!(child.exit.try_get(), None);
        assert!(work.is_idle());
        faults.resume_reap();
        assert_eq!(within("the advisory", child.exit.wait()).await, outcome);
    }

    #[tokio::test]
    async fn a_consuming_abort_returns_unresolved_while_the_reaper_keeps_the_original_child() {
        let mut root = tempfile::tempdir().unwrap();
        let work = Arc::new(SpawnWork::default());
        let cleanup = ReapOnFailure::new(&work, &mut root);
        let root = cleanup.root();
        let manager = LinuxHeldProcessManager::new(&fixture(), None, work.clone(), 1)
            .unwrap()
            .with_reap_return(Duration::from_millis(300));
        cleanup.watch(&manager);
        let faults = manager.reap_faults();
        let _release = ReleaseOnFailure(faults.clone());
        let (guard, child) = released_sleeper(&manager, root.path(), "exec sleep 20").await;
        let identity = guard.identity.clone();
        let proof = guard.completion().unwrap();
        faults.inject_inconclusive_wait();
        // The consuming form returns at the bound with the typed result, and the
        // guard it consumed is gone.
        let started = Instant::now();
        let error = within("the bounded return", guard.abort())
            .await
            .unwrap_err();
        assert!(started.elapsed() < Duration::from_secs(10));
        let unresolved = ReapUnresolved::of(&error).expect("typed unresolved");
        assert_eq!(unresolved.state, Completion::Pending);
        assert_eq!(unresolved.identity, identity);
        until("the inconclusive observation", || {
            faults.inconclusive_wait_seen()
        })
        .await;
        // Nothing settled: no proof, the advisory keeps its empty first outcome,
        // the exact child and both admissions stay with its reaper, and exactly
        // one numeric kill was ever sent.
        assert_eq!(proof.state(), Completion::Pending);
        assert_eq!(child.exit.try_get(), Some(ExitOutcome::default()));
        assert!(!work.is_idle());
        assert_eq!(manager.slots.available_permits(), 0);
        assert_eq!(faults.signals_sent(), 1);
        assert_eq!(manager.unresolved_reaps(), vec![identity.clone()]);
        // Persistent: the same exact attempt can be asked again, from a guard
        // taken up after the consumed one is gone, and again stays unresolved
        // without a further signal or any inference from the silence.
        for _ in 0..2 {
            let again = manager.retain_child(&identity).unwrap();
            let error = within("the retry's bounded return", {
                again.prove_reap_within(Duration::from_millis(150))
            })
            .await
            .unwrap_err();
            assert_eq!(
                ReapUnresolved::of(&error).unwrap().state,
                Completion::Pending
            );
            assert_eq!(proof.state(), Completion::Pending);
            assert_eq!(faults.signals_sent(), 1);
            assert!(!work.is_idle());
        }
        // Recovery: the reaper's own wait succeeds and the retry proves the same
        // child, after which its admission is back and nothing is unresolved.
        faults.resume_reap();
        let guard = manager.retain_child(&identity).unwrap();
        let outcome = within("the proof of the same child", guard.prove_reap())
            .await
            .unwrap();
        assert_eq!(outcome.signal, Some(9));
        assert_eq!(proof.state(), Completion::Reaped(outcome));
        within("admission to return", work.wait_idle()).await;
        assert_eq!(manager.slots.available_permits(), 1);
        assert!(manager.unresolved_reaps().is_empty());
        assert_eq!(faults.signals_sent(), 1);
        assert!(manager.observe(identity.pid).unwrap().is_none());
    }

    #[test]
    fn a_teardown_that_cannot_confirm_the_reap_is_a_named_failure() {
        let work = Arc::new(SpawnWork::default());
        let lease = work.track().unwrap();
        let message = bounded_teardown(&work, None, Duration::from_millis(100)).unwrap_err();
        assert!(
            message.contains("original-child cleanup unresolved"),
            "{message}"
        );
        drop(lease);
        bounded_teardown(&work, None, Duration::from_millis(100)).unwrap();
    }

    /// Idle admission is not proof. A child whose reaper published nothing is
    /// named, and the root that child may still be working in is persisted,
    /// not removed.
    #[test]
    fn a_teardown_without_the_proof_names_the_child_and_persists_the_root() {
        let pid = std::process::id();
        let identity = ProcessIdentity {
            pid,
            start: kernel_start(pid).unwrap().unwrap(),
        };
        let faults = ReapFaults::default();
        let (_sender, receiver) = watch::channel(Completion::Pending);
        faults.record(OriginalCompletion {
            identity: identity.clone(),
            rx: receiver,
            signalled_by_shutdown: Arc::default(),
        });
        let work = SpawnWork::default();
        assert!(work.is_idle());
        let message =
            bounded_teardown(&work, Some(&faults), Duration::from_millis(100)).unwrap_err();
        assert!(
            message.contains("original-child cleanup unresolved"),
            "{message}"
        );
        assert!(message.contains(&format!("{}", identity.pid)), "{message}");
        assert!(message.contains("idle: true"), "{message}");

        // The real directory guard gives up cleanup before renaming the root.
        let parent = tempfile::tempdir().unwrap();
        let mut root = tempfile::tempdir_in(parent.path()).unwrap();
        let original = root.path().to_owned();
        std::fs::write(original.join("child-cwd-marker"), b"").unwrap();
        let work = Arc::new(SpawnWork::default());
        let mut cleanup = ReapOnFailure::new(&work, &mut root);
        let kept = cleanup.persist_root();
        assert!(kept.contains("retained-unresolved"), "{kept}");
        drop(cleanup);
        drop(root);
        assert!(!original.exists());
        let moved = format!("{}.retained-unresolved", original.display());
        assert!(Path::new(&moved).join("child-cwd-marker").is_file());
    }

    /// Everything a failing fixture's unwind leaves behind, read at the point
    /// where its scratch root would be removed.
    #[derive(Default)]
    struct AtRootRemoval {
        paused_live: bool,
        idle: bool,
        unproved: Option<Vec<ProcessIdentity>>,
        root_present: bool,
    }

    /// Dropped where the scratch root is removed: after the teardown.
    struct RootRemoval {
        work: Arc<SpawnWork>,
        faults: Arc<Mutex<Option<Arc<ReapFaults>>>>,
        root: std::path::PathBuf,
        seen: Arc<Mutex<AtRootRemoval>>,
    }
    impl Drop for RootRemoval {
        fn drop(&mut self) {
            let faults = self
                .faults
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .clone();
            let mut seen = self.seen.lock().unwrap_or_else(|e| e.into_inner());
            seen.idle = self.work.is_idle();
            seen.unproved = faults.map(|faults| faults.unproved());
            seen.root_present = self.root.exists();
        }
    }

    /// The marker of the one failure this fixture forces.
    const FORCED: &str = "forced fixture failure with the original child live at the pause";

    /// A fixture whose assertion fails while the barrier is armed and the
    /// original child is still live and supervised. The body is the failing
    /// fixture, run as its own task so its unwind is observed from outside: the
    /// failure is the forced one (never a barrier wait or a teardown failure),
    /// the barrier was reached with the child live, and when the scratch root
    /// would be removed the barrier is released, the live child stopped and
    /// affirmatively proved reaped, its admission returned and nothing of it
    /// left in the kernel.
    #[tokio::test]
    async fn a_failed_fixture_with_the_child_live_at_the_pause_is_torn_down_before_its_root_goes() {
        let work = Arc::new(SpawnWork::default());
        let seen = Arc::new(Mutex::new(AtRootRemoval::default()));
        let identity = Arc::new(Mutex::new(None));
        let faults_slot = Arc::new(Mutex::new(None));
        let body = tokio::spawn({
            let (work, seen, identity, faults_slot) = (
                work.clone(),
                seen.clone(),
                identity.clone(),
                faults_slot.clone(),
            );
            async move {
                let mut root = tempfile::tempdir().unwrap();
                let _removal = RootRemoval {
                    work: work.clone(),
                    faults: faults_slot.clone(),
                    root: root.path().to_owned(),
                    seen: seen.clone(),
                };
                let cleanup = ReapOnFailure::new(&work, &mut root);
                let root = cleanup.root();
                let manager =
                    LinuxHeldProcessManager::new(&fixture(), None, work.clone(), 1).unwrap();
                cleanup.watch(&manager);
                let faults = manager.reap_faults();
                *faults_slot.lock().unwrap() = Some(faults.clone());
                let (guard, _child) =
                    released_sleeper(&manager, root.path(), "exec sleep 20").await;
                let proof = guard.completion().unwrap();
                *identity.lock().unwrap() = Some(guard.identity.clone());
                // Arm the barrier in the supervising loop: it stops there with
                // the child live and nothing asked of it.
                faults.pause_settle(SettleStage::WhileLive);
                until("the reaper to stop at the barrier", || {
                    faults.settle_paused_at() == Some(SettleStage::WhileLive)
                })
                .await;
                seen.lock().unwrap().paused_live = proof.state() == Completion::Pending
                    && kernel_start(guard.identity.pid).unwrap().as_ref()
                        == Some(&guard.identity.start);
                panic!("{}", FORCED);
            }
        });
        let failure = within("the forced fixture failure", body)
            .await
            .unwrap_err()
            .try_into_panic()
            .expect("the fixture must fail by panicking");
        assert_eq!(
            failure.downcast_ref::<String>().map(String::as_str),
            Some(FORCED),
            "the failure is the forced one, not a barrier wait or a teardown failure"
        );
        let seen = seen.lock().unwrap();
        assert!(seen.paused_live, "the armed barrier held a live child");
        assert!(seen.root_present, "the root outlives the teardown");
        assert!(seen.idle, "admission was returned before the root went");
        assert_eq!(
            seen.unproved,
            Some(Vec::new()),
            "the original child's proof was published before the root went"
        );
        let identity = identity.lock().unwrap().clone().unwrap();
        assert!(
            kernel_start(identity.pid)
                .unwrap()
                .is_none_or(|start| start != identity.start),
            "no survivor of the original child"
        );
        assert!(work.is_idle());
    }

    /// The first ask after the reaper finished. The consuming return loses
    /// nothing: the reaper reaps, returns admission, publishes and drops its
    /// registry entry, all before the caller asks, and the capability the
    /// error carries still gets that child's definitive proof, with no registry
    /// lookup and no durable lease involved.
    #[tokio::test]
    async fn the_first_retry_after_publication_gets_the_original_proof_from_the_returned_error() {
        let mut root = tempfile::tempdir().unwrap();
        let work = Arc::new(SpawnWork::default());
        let cleanup = ReapOnFailure::new(&work, &mut root);
        let root = cleanup.root();
        let manager = LinuxHeldProcessManager::new(&fixture(), None, work.clone(), 1)
            .unwrap()
            .with_reap_return(Duration::from_millis(300));
        cleanup.watch(&manager);
        let faults = manager.reap_faults();
        let (guard, child) = released_sleeper(&manager, root.path(), "exec sleep 20").await;
        let identity = guard.identity.clone();
        let observer = guard.completion().unwrap();
        faults.inject_inconclusive_wait();
        let error = within("the bounded return", guard.abort())
            .await
            .unwrap_err();
        let unresolved = ReapUnresolved::of(&error).expect("typed unresolved");
        assert_eq!(unresolved.state, Completion::Pending);
        assert_eq!(unresolved.identity, identity);
        until("the inconclusive observation", || {
            faults.inconclusive_wait_seen()
        })
        .await;
        // The consumed guard is gone and a persistent inconclusive wait stays
        // unresolved on the capability too, without a signal.
        let sent = faults.signals_sent();
        let again = within(
            "the capability's bounded wait",
            unresolved.prove_within(Duration::from_millis(150)),
        )
        .await
        .unwrap_err();
        assert_eq!(
            ReapUnresolved::of(&again).unwrap().state,
            Completion::Pending
        );
        assert_eq!(faults.signals_sent(), sent);
        // The reaper finishes before anyone asks again. Each step is observed
        // from outside, none through the capability being tested.
        faults.resume_reap();
        within("admission to return", work.wait_idle()).await;
        let Completion::Reaped(published) = within(
            "the publication",
            observer.wait_within(Duration::from_secs(30)),
        )
        .await
        else {
            panic!("the reaper must publish the proof")
        };
        until("the registry to drop the child", || {
            manager.unresolved_reaps().is_empty()
        })
        .await;
        assert!(
            manager.retain_child(&identity).is_err(),
            "the registry entry is gone: a lookup can no longer find the child"
        );
        // The advisory keeps its empty first outcome (ADR 0030): the proof is
        // the only definitive evidence, and it is the retained one that is asked.
        assert_eq!(child.exit.try_get(), Some(ExitOutcome::default()));
        // The first ask after publication: the retained proof, for this child.
        let proved = within(
            "the retained proof",
            unresolved.prove_within(Duration::from_secs(5)),
        )
        .await
        .unwrap();
        assert_eq!(proved, published);
        assert_eq!(proved.signal, Some(9));
        assert_eq!(faults.signals_sent(), sent);
        assert!(faults.unproved().is_empty());
    }

    /// A reaper that ended without proof stays a definitive refusal on the
    /// retained capability; absence of the child is never read as a reap.
    #[tokio::test]
    async fn a_lost_reaper_stays_a_definitive_refusal_on_the_returned_error() {
        let mut root = tempfile::tempdir().unwrap();
        let work = Arc::new(SpawnWork::default());
        let cleanup = ReapOnFailure::new(&work, &mut root);
        let root = cleanup.root();
        let manager = LinuxHeldProcessManager::new(&fixture(), None, work.clone(), 1)
            .unwrap()
            .with_reap_return(Duration::from_millis(300));
        cleanup.watch(&manager);
        let faults = manager.reap_faults();
        let (guard, _child) = released_sleeper(&manager, root.path(), "exec sleep 20").await;
        let identity = guard.identity.clone();
        faults.lose_proof();
        let error = within("the lost return", guard.abort()).await.unwrap_err();
        let unresolved = ReapUnresolved::of(&error).expect("typed unresolved");
        assert_eq!(unresolved.state, Completion::Lost);
        within("admission to return", work.wait_idle()).await;
        assert!(manager.retain_child(&identity).is_err());
        let refusal = within(
            "the retained refusal",
            unresolved.prove_within(Duration::from_secs(5)),
        )
        .await
        .unwrap_err();
        let refusal = ReapUnresolved::of(&refusal).expect("typed refusal");
        assert_eq!(refusal.state, Completion::Lost);
        assert_eq!(refusal.identity, identity);
    }

    #[tokio::test]
    async fn cancelled_abort_future_keeps_native_reap_ownership() {
        let mut root = tempfile::tempdir().unwrap();
        let work = Arc::new(SpawnWork::default());
        let cleanup = ReapOnFailure::new(&work, &mut root);
        let root = cleanup.root();
        let manager = LinuxHeldProcessManager::new(&fixture(), None, work.clone(), 1).unwrap();
        cleanup.watch(&manager);
        let held = spawn(&manager, root.path(), "/bin/true", &[], StdioMode::Ignore)
            .await
            .unwrap();
        let pid = held.identity().pid;
        let mut future = Box::pin(held.abort());
        if let std::task::Poll::Ready(result) = futures::poll!(future.as_mut()) {
            result.unwrap();
        }
        drop(future);
        tokio::time::timeout(Duration::from_secs(3), work.wait_idle())
            .await
            .unwrap();
        assert!(!Path::new(&format!("/proc/{pid}")).exists());
        assert_eq!(manager.slots.available_permits(), 1);
    }

    #[tokio::test]
    async fn invalid_requests_create_no_child_and_unqualified_image_is_reaped() {
        let mut root = tempfile::tempdir().unwrap();
        let work = Arc::new(SpawnWork::default());
        let cleanup = ReapOnFailure::new(&work, &mut root);
        let root = cleanup.root();
        let manager =
            LinuxHeldProcessManager::new(&fixture(), Some(EnvSnapshot::default()), work.clone(), 1)
                .unwrap();
        for (command, args) in [
            ("", Vec::new()),
            ("/bin/true", vec!["\0".into()]),
            ("/bin/true", vec!["x".into(); 4097]),
        ] {
            let error = match spawn(&manager, root.path(), command, &args, StdioMode::Ignore).await
            {
                Err(error) => error,
                Ok(_) => panic!("accepted invalid request"),
            };
            assert!(matches!(
                error,
                Error::Domain(orch_domain::DomainError::InvalidArguments(_))
            ));
            assert_eq!(manager.hooks.pid.load(Ordering::SeqCst), 0);
            assert!(work.is_idle());
            assert_eq!(manager.slots.available_permits(), 1);
        }
        let image = tempfile::NamedTempFile::new().unwrap();
        std::fs::copy("/bin/true", image.path()).unwrap();
        std::fs::set_permissions(
            image.path(),
            std::os::unix::fs::PermissionsExt::from_mode(0o700),
        )
        .unwrap();
        let image = image.into_temp_path();
        let unqualified = LinuxHeldProcessManager::new(&image, None, work.clone(), 1).unwrap();
        cleanup.watch(&unqualified);
        assert!(
            spawn(
                &unqualified,
                root.path(),
                "/bin/true",
                &[],
                StdioMode::Ignore
            )
            .await
            .is_err()
        );
        assert_eq!(unqualified.hooks.launches.load(Ordering::SeqCst), 0);
        assert_eq!(
            unqualified.hooks.reaped.lock().unwrap().unwrap().code,
            Some(0)
        );
        assert!(work.is_idle());
    }
    #[tokio::test]
    async fn bound_worker_signals_are_bounded_group_scoped_and_stale_controls_leave_canary_alive() {
        use tokio::io::{AsyncBufReadExt, BufReader};
        let mut root = tempfile::tempdir().unwrap();
        let work = Arc::new(SpawnWork::default());
        let cleanup = ReapOnFailure::new(&work, &mut root);
        let root = cleanup.root();
        let manager = LinuxHeldProcessManager::new(&fixture(), None, work.clone(), 2).unwrap();
        cleanup.watch(&manager);
        manager
            .hooks
            .pause_supervision
            .store(true, Ordering::SeqCst);
        let args = vec!["-c".into(), "/bin/sleep 20 & printf '%s\n' $!; wait".into()];
        let held = spawn(&manager, root.path(), "/bin/sh", &args, StdioMode::Ignore)
            .await
            .unwrap();
        let identity = held.identity().clone();
        let supervisor = manager.supervisor_for(&identity).unwrap();
        let control = manager.owned_control(&identity).unwrap();
        let canary = spawn(
            &manager,
            root.path(),
            "/bin/sh",
            &["-c".into(), "printf alive > canary".into()],
            StdioMode::Ignore,
        )
        .await
        .unwrap();
        let canary_identity = canary.identity().clone();
        let mut child = held.release().unwrap();
        let mut line = String::new();
        let mut reader = BufReader::new(child.stdout.take().unwrap());
        tokio::time::timeout(Duration::from_secs(3), reader.read_line(&mut line))
            .await
            .unwrap()
            .unwrap();
        let descendant = line.trim().parse::<u32>().unwrap();
        supervisor.kill(canary_identity.pid, Signal::Kill);
        assert!(!supervisor.is_alive(canary_identity.pid));
        assert!(control.signal.lock().unwrap().is_none());
        let wrong = ProcessIdentity {
            pid: identity.pid,
            start: ProcessStart::from_recorded("foreign-start").unwrap(),
        };
        assert!(manager.supervisor_for(&wrong).is_err());
        supervisor.kill(identity.pid, Signal::Hup);
        assert!(matches!(*control.signal.lock().unwrap(), Some(Signal::Hup)));
        assert!(!control.request_signal(Signal::Int));
        assert!(control.request_signal(Signal::Term));
        supervisor.kill(identity.pid, Signal::Kill);
        assert!(!control.request_signal(Signal::Term));
        assert!(matches!(
            *control.signal.lock().unwrap(),
            Some(Signal::Kill)
        ));
        manager
            .hooks
            .pause_supervision
            .store(false, Ordering::SeqCst);
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(3), child.exit.wait())
                .await
                .unwrap()
                .signal,
            Some(9)
        );
        tokio::time::timeout(Duration::from_secs(3), async {
            while manager.observe(descendant).unwrap().is_some() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert!(!supervisor.is_alive(identity.pid));
        supervisor.kill(identity.pid, Signal::Term);
        supervisor.kill(canary_identity.pid, Signal::Kill);
        assert!(control.signal_closed.load(Ordering::SeqCst));
        assert!(!control.request_signal(Signal::Kill));
        assert_eq!(
            manager.observe(canary_identity.pid).unwrap(),
            Some(canary_identity.start.clone())
        );
        assert!(!root.path().join("canary").exists());
        let canary = canary.release().unwrap();
        assert!(canary.exit.wait().await.success());
        assert_eq!(std::fs::read(root.path().join("canary")).unwrap(), b"alive");
        work.wait_idle().await;
    }

    #[tokio::test]
    async fn queued_signal_racing_definitive_reap_cannot_reselect_another_child() {
        let mut root = tempfile::tempdir().unwrap();
        let work = Arc::new(SpawnWork::default());
        let cleanup = ReapOnFailure::new(&work, &mut root);
        let root = cleanup.root();
        let manager = LinuxHeldProcessManager::new(&fixture(), None, work.clone(), 2).unwrap();
        cleanup.watch(&manager);
        manager
            .hooks
            .pause_supervision
            .store(true, Ordering::SeqCst);
        let held = spawn(&manager, root.path(), "/bin/true", &[], StdioMode::Ignore)
            .await
            .unwrap();
        let identity = held.identity().clone();
        let supervisor = manager.supervisor_for(&identity).unwrap();
        let control = manager.owned_control(&identity).unwrap();
        let canary = spawn(&manager, root.path(), "/bin/true", &[], StdioMode::Ignore)
            .await
            .unwrap();
        let canary_identity = canary.identity().clone();
        let child = held.release().unwrap();
        tokio::time::timeout(Duration::from_secs(3), async {
            loop {
                let stat = std::fs::read_to_string(format!("/proc/{}/stat", identity.pid)).unwrap();
                if stat.rsplit_once(") ").unwrap().1.starts_with("Z ") {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert!(control.request_signal(Signal::Kill));
        manager
            .hooks
            .pause_supervision
            .store(false, Ordering::SeqCst);
        assert_eq!(child.exit.wait().await.code, Some(0));
        assert!(!control.request_signal(Signal::Kill));
        assert!(!supervisor.is_alive(identity.pid));
        supervisor.kill(canary_identity.pid, Signal::Kill);
        supervisor.kill(identity.pid, Signal::Kill);
        assert_eq!(
            manager.observe(canary_identity.pid).unwrap(),
            Some(canary_identity.start)
        );
        canary.abort().await.unwrap();
        work.wait_idle().await;
    }

    /// The first, pre-release abort with the reaper's advisory withheld: the
    /// child is live and supervised and the barrier holds the reaper in its
    /// loop, so no outcome is ever published while the caller waits. The
    /// abort returns at the bound with the typed unresolved result and the
    /// original child's capability, sends no signal of its own, and leaves the
    /// child, its admission and its registry entry with the native reaper.
    /// Releasing the barrier then publishes the proof, and the capability
    /// returned earlier gets it after the consuming return.
    #[tokio::test]
    async fn a_first_abort_with_the_advisory_withheld_returns_unresolved_at_the_bound_and_keeps_the_child()
     {
        let mut root = tempfile::tempdir().unwrap();
        let work = Arc::new(SpawnWork::default());
        let cleanup = ReapOnFailure::new(&work, &mut root);
        let root = cleanup.root();
        let manager = LinuxHeldProcessManager::new(&fixture(), None, work.clone(), 1)
            .unwrap()
            .with_reap_return(Duration::from_millis(300));
        cleanup.watch(&manager);
        let faults = manager.reap_faults();
        // The reaper stops in its supervising loop once it has the child.
        faults.pause_settle(SettleStage::WhileLive);
        let held = spawn(
            &manager,
            root.path(),
            "/bin/sh",
            &["-c".into(), "exec sleep 20".into()],
            StdioMode::Ignore,
        )
        .await
        .unwrap();
        let identity = held.identity().clone();
        until("the reaper to stop at the barrier", || {
            faults.settle_paused_at() == Some(SettleStage::WhileLive)
        })
        .await;
        let observer = manager
            .retain_child(&identity)
            .unwrap()
            .completion()
            .unwrap();
        let started = Instant::now();
        let error = within("the first abort's bound", held.abort())
            .await
            .unwrap_err();
        let elapsed = started.elapsed();
        assert!(
            elapsed >= Duration::from_millis(250) && elapsed < Duration::from_secs(5),
            "the abort returned at its bound, not early and not unbounded: {elapsed:?}"
        );
        let unresolved = ReapUnresolved::of(&error).expect("typed unresolved, not an opaque error");
        assert_eq!(unresolved.state, Completion::Pending);
        assert_eq!(unresolved.identity, identity);
        // Nothing was published and nothing was signalled: the child is the
        // same live one, with its admission and its registry entry.
        assert_eq!(observer.state(), Completion::Pending);
        assert_eq!(faults.signals_sent(), 0);
        // The reaper has not reaped: admission is still charged and the
        // registry still lists the exact child as unresolved (the child's own
        // pipes closed with the consumed owner, so it may already be a zombie).
        assert!(!work.is_idle());
        assert_eq!(manager.slots.available_permits(), 0);
        assert_eq!(manager.unresolved_reaps(), vec![identity.clone()]);
        let retained = manager.retain_child(&identity).unwrap();
        // The same attempt, asked again while the advisory is still silent.
        let again = within(
            "the capability's bounded wait",
            unresolved.prove_within(Duration::from_millis(100)),
        )
        .await
        .unwrap_err();
        assert_eq!(
            ReapUnresolved::of(&again).unwrap().state,
            Completion::Pending
        );
        assert_eq!(faults.signals_sent(), 0);
        // Publication, then the retry through the returned capability.
        faults.resume_reap();
        let outcome = within(
            "the proof",
            unresolved.prove_within(Duration::from_secs(10)),
        )
        .await
        .expect("the proof reaches the capability after the consuming return");
        assert!(outcome.is_affirmed());
        assert_eq!(observer.state(), Completion::Reaped(outcome));
        assert!(
            kernel_start(identity.pid)
                .unwrap()
                .is_none_or(|start| start != identity.start)
        );
        work.wait_idle().await;
        drop(retained);
    }

    /// An inconclusive reap observation publishes the empty advisory at once:
    /// the first abort answers without waiting for its bound, typed and with
    /// the capability, and a definitive proof that arrives while the advisory
    /// is empty is not reported as unresolved.
    #[tokio::test]
    async fn a_first_abort_with_an_empty_advisory_is_typed_at_once_and_a_published_proof_is_not_unresolved()
     {
        let mut root = tempfile::tempdir().unwrap();
        let work = Arc::new(SpawnWork::default());
        let cleanup = ReapOnFailure::new(&work, &mut root);
        let root = cleanup.root();
        let manager = LinuxHeldProcessManager::new(&fixture(), None, work.clone(), 2)
            .unwrap()
            .with_reap_return(Duration::from_secs(8));
        cleanup.watch(&manager);
        let faults = manager.reap_faults();
        let held = spawn(
            &manager,
            root.path(),
            "/bin/sh",
            &["-c".into(), "exec sleep 20".into()],
            StdioMode::Ignore,
        )
        .await
        .unwrap();
        let identity = held.identity().clone();
        faults.inject_inconclusive_wait();
        let started = Instant::now();
        let error = within("the empty-advisory abort", held.abort())
            .await
            .unwrap_err();
        assert!(
            started.elapsed() < Duration::from_secs(6),
            "an empty advisory does not wait for the bound"
        );
        let unresolved = ReapUnresolved::of(&error).expect("typed unresolved");
        assert_eq!(unresolved.state, Completion::Pending);
        assert_eq!(unresolved.identity, identity);
        until("the inconclusive observation", || {
            faults.inconclusive_wait_seen()
        })
        .await;
        faults.resume_reap();
        within(
            "the proof",
            unresolved.prove_within(Duration::from_secs(10)),
        )
        .await
        .expect("the same child is proved reaped after the consuming return");
        // The advisory notifier is dropped without an outcome, but the
        // definitive proof is published first: that is a reap, not a doubt.
        faults.drop_advisory_notifier();
        let held = spawn(
            &manager,
            root.path(),
            "/bin/sh",
            &["-c".into(), "exec sleep 20".into()],
            StdioMode::Ignore,
        )
        .await
        .unwrap();
        within("an abort whose advisory is dropped", held.abort())
            .await
            .expect("the published proof settles the first abort");
        work.wait_idle().await;
    }

    /// [`spawn`] through the evidenced entry point.
    async fn spawn_evidenced(
        manager: &LinuxHeldProcessManager,
        root: &Path,
    ) -> std::result::Result<HeldChild, LaunchFailure> {
        manager
            .spawn_held_evidenced(
                NoopSpawnAdmission.reserve().await,
                HeldSpawn {
                    command: "/bin/true",
                    args: &[],
                    entry: HeldEntry::SharedRoot(root),
                    env: Default::default(),
                    stdin: StdioMode::Ignore,
                    inherit_env: EnvInheritance::Full,
                },
            )
            .await
    }

    /// Launch evidence: what a failed launch proves about its child is told
    /// from what it does not, and the port's own error is unchanged.
    #[tokio::test]
    async fn a_failed_launch_proves_no_child_or_a_reaped_one_and_otherwise_says_nothing() {
        let mut root = tempfile::tempdir().unwrap();
        let work = Arc::new(SpawnWork::default());
        let cleanup = ReapOnFailure::new(&work, &mut root);
        let root = cleanup.root();
        let mut manager = LinuxHeldProcessManager::new(&fixture(), None, work.clone(), 1).unwrap();
        cleanup.watch(&manager);
        // Refused before any process: not a directory.
        let file = root.path().join("file");
        std::fs::write(&file, b"not a directory").unwrap();
        let failure = match spawn_evidenced(&manager, &file).await {
            Err(failure) => failure,
            Ok(_) => panic!("accepted non-directory"),
        };
        assert_eq!(failure.evidence, Some(LaunchEvidence::NeverLaunched));
        assert_eq!(manager.hooks.pid.load(Ordering::SeqCst), 0);
        // The port's error keeps its variant and exit code ...
        assert!(matches!(
            failure.error,
            Error::Domain(orch_domain::DomainError::Workspace { .. })
        ));
        // ... and the marked form reads the same and gives the cause back.
        let shown = failure.error.to_string();
        let marked = failure.into_error();
        assert_eq!(marked.to_string(), shown);
        let marker = LaunchRefused::of(&marked).expect("marked");
        assert_eq!(marker.evidence, LaunchEvidence::NeverLaunched);
        assert!(matches!(
            marker.cause(),
            Error::Domain(orch_domain::DomainError::Workspace { .. })
        ));
        assert!(matches!(
            LaunchRefused::into_cause(marked),
            Error::Domain(orch_domain::DomainError::Workspace { .. })
        ));
        assert!(LaunchRefused::of(&Error::other("plain")).is_none());
        assert!(matches!(
            LaunchRefused::into_cause(Error::other("plain")),
            Error::Domain(orch_domain::DomainError::Other(_))
        ));
        // Closed admission: no process either.
        work.seal();
        let failure = match spawn_evidenced(&manager, root.path()).await {
            Err(failure) => failure,
            Ok(_) => panic!("accepted after the work was sealed"),
        };
        assert_eq!(failure.evidence, Some(LaunchEvidence::NeverLaunched));
        // The spawn itself fails (an image that no longer executes): the
        // standard library reaped what it forked, so no child exists.
        let image = fixture();
        let fresh = Arc::new(SpawnWork::default());
        let broken = LinuxHeldProcessManager::new(&image, None, fresh.clone(), 1).unwrap();
        std::fs::write(&image, b"").unwrap();
        let root = tempfile::tempdir().unwrap();
        let failure = match spawn_evidenced(&broken, root.path()).await {
            Err(failure) => failure,
            Ok(_) => panic!("an empty image must not launch"),
        };
        assert_eq!(failure.evidence, Some(LaunchEvidence::NeverLaunched));
        assert_eq!(broken.slots.available_permits(), 1);
        assert!(fresh.is_idle());
        drop(cleanup);
        // A child that was created, killed and reaped before the failure came
        // back: the wrong working directory is refused after the spawn.
        let mut root = tempfile::tempdir().unwrap();
        let work = Arc::new(SpawnWork::default());
        let cleanup = ReapOnFailure::new(&work, &mut root);
        let root = cleanup.root();
        manager = LinuxHeldProcessManager::new(&fixture(), None, work.clone(), 1).unwrap();
        cleanup.watch(&manager);
        manager.hooks = Arc::new(Hooks {
            wrong_cwd: true,
            ..Default::default()
        });
        let failure = match spawn_evidenced(&manager, root.path()).await {
            Err(failure) => failure,
            Ok(_) => panic!("accepted wrong cwd"),
        };
        assert_eq!(failure.evidence, Some(LaunchEvidence::LaunchedAndReaped));
        assert_ne!(
            manager.hooks.pid.load(Ordering::SeqCst),
            0,
            "a child existed"
        );
        // What the evidence claims is already true when the error returns.
        assert!(manager.hooks.reaped.lock().unwrap().is_some());
        assert!(work.is_idle());
        assert_eq!(manager.slots.available_permits(), 1);
        let marked = failure.into_error();
        assert_eq!(
            LaunchRefused::of(&marked).unwrap().evidence,
            LaunchEvidence::LaunchedAndReaped
        );
        // No answer, no evidence: a launch may have happened.
        let silent = LaunchFailure::unknown(Error::other("held worker exited"));
        let bare = silent.into_error();
        assert!(LaunchRefused::of(&bare).is_none());
    }

    #[tokio::test]
    async fn setup_refusal_after_spawn_requires_definitive_reap_evidence() {
        let root = tempfile::tempdir().unwrap();
        let work = Arc::new(SpawnWork::default());
        let mut manager = LinuxHeldProcessManager::new(&fixture(), None, work.clone(), 1).unwrap();
        manager.hooks = Arc::new(Hooks {
            wrong_cwd: true,
            ..Default::default()
        });
        manager.reap_faults().lose_proof();
        let record = LaunchRecord::new();
        let failure = match spawn_recorded(&manager, root.path(), &record).await {
            Err(failure) => failure,
            Ok(_) => panic!("accepted wrong cwd"),
        };
        assert!(LaunchRefused::of(&failure.into_error()).is_none());
        assert!(matches!(
            record.settle_within(Duration::from_secs(1)).await,
            LaunchSettlement::Uncertain {
                pid: Some(_),
                state: Completion::Lost,
            }
        ));
        assert!(work.is_idle());
    }

    /// An affirmed advisory beside a lost proof is not a reap: the reaper
    /// reaped the child and told the advisory, but ended without publishing
    /// its definitive proof. A consuming abort and a stop of the exact child
    /// both keep that as the definitive refusal, never `Ok` or `Stopped`, and
    /// the same fault without the loss is the reap it always was.
    #[tokio::test]
    async fn a_lost_proof_defeats_an_affirmed_advisory_on_abort_and_on_stop() {
        let mut root = tempfile::tempdir().unwrap();
        let work = Arc::new(SpawnWork::default());
        let cleanup = ReapOnFailure::new(&work, &mut root);
        let root = cleanup.root();
        let manager = LinuxHeldProcessManager::new(&fixture(), None, work.clone(), 2)
            .unwrap()
            .with_reap_return(Duration::from_secs(8));
        cleanup.watch(&manager);
        let faults = manager.reap_faults();
        let args = ["-c".to_string(), "exec sleep 20".to_string()];
        let sleeper = || spawn(&manager, root.path(), "/bin/sh", &args, StdioMode::Ignore);
        // The unfaulted abort is the reap.
        within("a plain abort", sleeper().await.unwrap().abort())
            .await
            .expect("a published proof is a reap");
        // Abort: the advisory is affirmed, the proof is lost.
        faults.lose_proof();
        let held = sleeper().await.unwrap();
        let identity = held.identity().clone();
        let error = within("the lost abort", held.abort()).await.unwrap_err();
        let unresolved = ReapUnresolved::of(&error).expect("typed refusal");
        assert_eq!(unresolved.state, Completion::Lost);
        assert_eq!(unresolved.identity, identity);
        assert_eq!(
            unresolved.completion().state(),
            Completion::Lost,
            "the evidence the capability holds is the definitive refusal"
        );
        // Stop of the exact child: the same.
        faults.lose_proof();
        let held = sleeper().await.unwrap();
        let identity = held.identity().clone();
        let error = within(
            "the lost stop",
            manager.stop_identified(&identity, Duration::from_millis(100)),
        )
        .await
        .unwrap_err();
        let unresolved = ReapUnresolved::of(&error).expect("typed refusal, not text");
        assert_eq!(unresolved.state, Completion::Lost);
        assert_eq!(unresolved.identity, identity);
        drop(held);
        // The stop without the loss is a stop.
        let held = sleeper().await.unwrap();
        let identity = held.identity().clone();
        assert_eq!(
            within(
                "the stop",
                manager.stop_identified(&identity, Duration::from_millis(100))
            )
            .await
            .unwrap(),
            IdentifiedStop::Stopped
        );
        drop(held);
        work.wait_idle().await;
    }

    /// A stop or a bound supervisor's `kill_with_grace` with the advisory
    /// withheld returns at `grace` plus the return bound, typed and with the
    /// child's capability, instead of waiting for an advisory that never comes.
    /// Nothing is signalled beyond the one stop request, and the same child is
    /// proved once the reaper publishes.
    #[tokio::test]
    async fn a_stop_with_the_advisory_withheld_is_bounded_typed_and_keeps_the_child() {
        let mut root = tempfile::tempdir().unwrap();
        let work = Arc::new(SpawnWork::default());
        let cleanup = ReapOnFailure::new(&work, &mut root);
        let root = cleanup.root();
        let manager = LinuxHeldProcessManager::new(&fixture(), None, work.clone(), 1)
            .unwrap()
            .with_reap_return(Duration::from_millis(300));
        cleanup.watch(&manager);
        let faults = manager.reap_faults();
        faults.pause_settle(SettleStage::WhileLive);
        let held = spawn(
            &manager,
            root.path(),
            "/bin/sh",
            &["-c".into(), "exec sleep 20".into()],
            StdioMode::Ignore,
        )
        .await
        .unwrap();
        let identity = held.identity().clone();
        until("the reaper to stop at the barrier", || {
            faults.settle_paused_at() == Some(SettleStage::WhileLive)
        })
        .await;
        let supervisor = manager.supervisor_for(&identity).unwrap();
        let started = Instant::now();
        within(
            "the bounded kill_with_grace",
            supervisor.kill_with_grace(identity.pid, Duration::from_millis(100)),
        )
        .await;
        let elapsed = started.elapsed();
        assert!(
            elapsed >= Duration::from_millis(350) && elapsed < Duration::from_secs(5),
            "grace plus the return bound, not forever: {elapsed:?}"
        );
        let started = Instant::now();
        let error = within(
            "the bounded stop",
            manager.stop_identified(&identity, Duration::from_millis(100)),
        )
        .await
        .unwrap_err();
        let elapsed = started.elapsed();
        assert!(
            elapsed >= Duration::from_millis(350) && elapsed < Duration::from_secs(5),
            "grace plus the return bound, not forever: {elapsed:?}"
        );
        let unresolved = ReapUnresolved::of(&error).expect("typed unresolved");
        assert_eq!(unresolved.state, Completion::Pending);
        assert_eq!(unresolved.identity, identity);
        assert_eq!(faults.signals_sent(), 0, "no numeric signal was sent");
        assert!(!work.is_idle(), "the reaper still owns the admission");
        assert_eq!(manager.unresolved_reaps(), vec![identity.clone()]);
        faults.resume_reap();
        within(
            "the proof",
            unresolved.prove_within(Duration::from_secs(10)),
        )
        .await
        .expect("the capability gets the same child's proof");
        work.wait_idle().await;
        drop(held);
    }

    async fn spawn_recorded(
        manager: &LinuxHeldProcessManager,
        root: &Path,
        record: &LaunchRecord,
    ) -> std::result::Result<HeldChild, LaunchFailure> {
        manager
            .spawn_held_recorded(
                NoopSpawnAdmission.reserve().await,
                HeldSpawn {
                    command: "/bin/sh",
                    args: &["-c".into(), "exec sleep 20".into()],
                    entry: HeldEntry::SharedRoot(root),
                    env: Default::default(),
                    stdin: StdioMode::Ignore,
                    inherit_env: EnvInheritance::Full,
                },
                record,
            )
            .await
    }

    /// Poll a launch until the native thread has created its child and stopped
    /// at the `AfterSpawn` barrier, then drop the future unanswered, as a
    /// cancelled or abandoned caller does.
    async fn drop_the_launch_after_the_child_exists(
        manager: &LinuxHeldProcessManager,
        root: &Path,
        record: &LaunchRecord,
    ) {
        let faults = manager.reap_faults();
        faults.pause_settle(SettleStage::AfterSpawn);
        let mut launch = Box::pin(spawn_recorded(manager, root, record));
        let reached = async {
            while faults.settle_paused_at() != Some(SettleStage::AfterSpawn) {
                tokio::time::sleep(TICK).await;
            }
        };
        tokio::select! {
            _ = &mut launch => panic!("a paused launch must not answer"),
            _ = within("the launch to create its child", reached) => {}
        }
    }

    /// The evidence of a launch survives the launch future. Created and never
    /// polled it proves no child; polled, it is armed and nothing is proven
    /// until the native thread says so; and a future dropped after the child
    /// exists leaves the record naming that child, uncertain with no proof or
    /// a lost one, and the reap of that same child once its reaper proves it.
    #[tokio::test]
    async fn a_dropped_launch_leaves_its_record_to_prove_or_to_stay_uncertain() {
        let mut root = tempfile::tempdir().unwrap();
        let work = Arc::new(SpawnWork::default());
        let cleanup = ReapOnFailure::new(&work, &mut root);
        let root = cleanup.root();
        let manager = LinuxHeldProcessManager::new(&fixture(), None, work.clone(), 2).unwrap();
        cleanup.watch(&manager);
        let faults = manager.reap_faults();
        // Never polled: no child can exist, and the record says so.
        let unpolled = LaunchRecord::new();
        assert_eq!(unpolled.state(), LaunchState::Unpolled);
        assert_eq!(
            unpolled.settle_within(Duration::from_millis(50)).await,
            LaunchSettlement::NoLaunch
        );
        // Dropped with the child created: uncertain, naming the number, no
        // proof, and nothing inferred while the native thread is stopped.
        let record = LaunchRecord::new();
        drop_the_launch_after_the_child_exists(&manager, root.path(), &record).await;
        let LaunchState::Launched { pid, proof } = record.state() else {
            panic!("the thread recorded the child before anything else")
        };
        assert_eq!(proof, Completion::Pending);
        assert_eq!(
            record.settle_within(Duration::from_millis(200)).await,
            LaunchSettlement::Uncertain {
                pid: Some(pid),
                state: Completion::Pending
            }
        );
        // The dropped launch asked its thread to stop; released, the same
        // child is reaped and its own proof settles the record.
        faults.resume_reap();
        let LaunchSettlement::Reaped(outcome) =
            within("the record", record.settle_within(Duration::from_secs(20))).await
        else {
            panic!("the child's own reaper proves it")
        };
        assert!(outcome.is_affirmed());
        work.wait_idle().await;
    }

    /// The same, with the reaper losing its proof: a definitive refusal,
    /// never a reap and never retried into one.
    #[tokio::test]
    async fn a_dropped_launch_whose_reaper_loses_its_proof_stays_uncertain_for_good() {
        let mut root = tempfile::tempdir().unwrap();
        let work = Arc::new(SpawnWork::default());
        let cleanup = ReapOnFailure::new(&work, &mut root);
        let root = cleanup.root();
        let manager = LinuxHeldProcessManager::new(&fixture(), None, work.clone(), 1).unwrap();
        cleanup.watch(&manager);
        let faults = manager.reap_faults();
        let lost = LaunchRecord::new();
        faults.lose_proof();
        drop_the_launch_after_the_child_exists(&manager, root.path(), &lost).await;
        faults.resume_reap();
        let settled = within(
            "the lost record",
            lost.settle_within(Duration::from_secs(20)),
        )
        .await;
        assert!(
            matches!(
                settled,
                LaunchSettlement::Uncertain {
                    pid: Some(_),
                    state: Completion::Lost
                }
            ),
            "{settled:?}"
        );
        assert_eq!(
            lost.settle_within(Duration::from_millis(50)).await,
            settled,
            "asking again changes nothing"
        );
        work.wait_idle().await;
    }

    /// A launch future dropped after the native thread exists and before it
    /// spawned anything is still `Possible`: the default is that a child may
    /// exist. Only when the thread itself proves it did not spawn is that
    /// `NeverLaunched`.
    #[tokio::test]
    async fn a_dropped_launch_before_the_spawn_is_uncertain_until_the_thread_proves_no_launch() {
        let mut root = tempfile::tempdir().unwrap();
        let work = Arc::new(SpawnWork::default());
        let cleanup = ReapOnFailure::new(&work, &mut root);
        let root = cleanup.root();
        let manager = LinuxHeldProcessManager::new(&fixture(), None, work.clone(), 1).unwrap();
        cleanup.watch(&manager);
        let faults = manager.reap_faults();
        faults.pause_settle(SettleStage::BeforeSpawn);
        let record = LaunchRecord::new();
        {
            let mut launch = Box::pin(spawn_recorded(&manager, root.path(), &record));
            tokio::select! {
                _ = &mut launch => panic!("a paused launch must not answer"),
                _ = until("the thread to stop before it spawns", || {
                    faults.settle_paused_at() == Some(SettleStage::BeforeSpawn)
                }) => {}
            }
            assert_eq!(record.state(), LaunchState::Possible);
        }
        assert_eq!(record.state(), LaunchState::Possible);
        assert_eq!(
            record.settle_within(Duration::from_millis(200)).await,
            LaunchSettlement::Uncertain {
                pid: None,
                state: Completion::Pending
            },
            "nothing is proven while the native thread has not answered"
        );
        faults.resume_reap();
        assert_eq!(
            within(
                "the thread's own proof",
                record.settle_within(Duration::from_secs(20))
            )
            .await,
            LaunchSettlement::NoLaunch,
            "the dropped launch cancelled the thread before it spawned"
        );
        assert_eq!(manager.hooks.pid.load(Ordering::SeqCst), 0);
        work.wait_idle().await;
    }

    /// A launch that fails before the spawn is `NeverLaunched` in its record,
    /// and an answered launch leaves the record naming the delivered child.
    /// A released shell that notes each TERM and keeps running for up to 30 s.
    /// Its `<name>-ready` file says the trap is in place.
    fn resists(name: &str) -> String {
        format!(
            "trap 'printf t >> {name}-term' TERM; : > {name}-ready; i=0; \
             while [ $i -lt 600 ]; do /bin/sleep 0.05; i=$((i+1)); done"
        )
    }

    /// Far enough off that an assertion made before it did not wait for it, and
    /// near enough for a failed fixture's teardown to reach it.
    const LATE_CUTOFF: Duration = Duration::from_secs(15);
    const PROMPT: Duration = Duration::from_secs(5);

    #[tokio::test]
    async fn the_shutdown_grace_is_one_ten_second_cutoff_that_a_second_call_keeps() {
        let work = Arc::new(SpawnWork::default());
        let manager = LinuxHeldProcessManager::new(&fixture(), None, work, 1).unwrap();
        let before = Instant::now();
        let cutoff = manager.begin_shutdown_grace();
        let after = Instant::now();
        assert!(cutoff >= before + Duration::from_secs(10));
        assert!(cutoff <= after + Duration::from_secs(10));
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert_eq!(manager.begin_shutdown_grace(), cutoff);
    }

    #[tokio::test]
    async fn a_shutdown_terms_every_released_group_at_once_and_kills_at_ten_seconds() {
        let mut root = tempfile::tempdir().unwrap();
        let work = Arc::new(SpawnWork::default());
        let cleanup = ReapOnFailure::new(&work, &mut root);
        let root = cleanup.root();
        let manager = LinuxHeldProcessManager::new(&fixture(), None, work.clone(), 2).unwrap();
        cleanup.watch(&manager);
        // The first child has a group member of its own that notes its TERM.
        let with_member = format!("( {} ) & {}", resists("member"), resists("first"));
        let (first, _first_child) = released_sleeper(&manager, root.path(), &with_member).await;
        let (second, _second_child) =
            released_sleeper(&manager, root.path(), &resists("second")).await;
        let names = ["first", "member", "second"];
        until("the traps", || {
            names
                .iter()
                .all(|name| root.path().join(format!("{name}-ready")).exists())
        })
        .await;
        let cutoff = manager.begin_shutdown_grace();
        work.seal();
        until("a TERM for every process", || {
            names
                .iter()
                .all(|name| root.path().join(format!("{name}-term")).exists())
        })
        .await;
        assert!(Instant::now() < cutoff - PROMPT);
        let proofs = [first.completion().unwrap(), second.completion().unwrap()];
        for proof in &proofs {
            assert_eq!(proof.state(), Completion::Pending);
        }
        for proof in proofs {
            let state = proof.wait_within(TEARDOWN).await;
            assert!(Instant::now() >= cutoff, "killed before the cutoff");
            assert_eq!(
                state,
                Completion::Reaped(ExitOutcome {
                    code: None,
                    signal: Some(9)
                })
            );
        }
        within("admission to return", work.wait_idle()).await;
        assert_eq!(manager.slots.available_permits(), 2);
        first.disarm();
        second.disarm();
    }

    #[tokio::test]
    async fn an_abort_during_the_shutdown_grace_stays_quiet_until_the_cutoff() {
        let mut root = tempfile::tempdir().unwrap();
        let work = Arc::new(SpawnWork::default());
        let cleanup = ReapOnFailure::new(&work, &mut root);
        let root = cleanup.root();
        let manager = LinuxHeldProcessManager::new(&fixture(), None, work.clone(), 1)
            .unwrap()
            .with_shutdown_grace(Duration::from_secs(3));
        cleanup.watch(&manager);
        let (guard, child) = released_sleeper(&manager, root.path(), &resists("only")).await;
        let identity = guard.completion().unwrap().identity().clone();
        until("the trap", || root.path().join("only-ready").exists()).await;
        let cutoff = manager.begin_shutdown_grace();
        // The abort cancels and, at its own bound, has no proof.
        let early = guard.prove_reap_within(Duration::from_millis(500)).await;
        assert!(ReapUnresolved::of(&early.unwrap_err()).is_some());
        assert_eq!(manager.unresolved_reaps(), vec![identity.clone()]);
        // Dropping the cleanup owner is the other abort.
        drop(guard);
        until("the TERM", || root.path().join("only-term").exists()).await;
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert!(Instant::now() < cutoff);
        assert_eq!(child.exit.try_get(), None);
        assert_eq!(
            manager.observe(identity.pid).unwrap(),
            Some(identity.start.clone())
        );
        let again = manager.retain_child(&identity).unwrap();
        let outcome = within("the proof", again.prove_reap()).await.unwrap();
        assert!(Instant::now() >= cutoff, "killed before the cutoff");
        assert_eq!(outcome.signal, Some(9));
        within("admission to return", work.wait_idle()).await;
    }

    #[tokio::test]
    async fn a_seal_during_the_shutdown_grace_stays_quiet_until_the_cutoff() {
        let mut root = tempfile::tempdir().unwrap();
        let work = Arc::new(SpawnWork::default());
        let cleanup = ReapOnFailure::new(&work, &mut root);
        let root = cleanup.root();
        let manager = LinuxHeldProcessManager::new(&fixture(), None, work.clone(), 1)
            .unwrap()
            .with_shutdown_grace(Duration::from_secs(2));
        cleanup.watch(&manager);
        let (guard, child) = released_sleeper(&manager, root.path(), &resists("only")).await;
        until("the trap", || root.path().join("only-ready").exists()).await;
        let cutoff = manager.begin_shutdown_grace();
        work.seal();
        until("the TERM", || root.path().join("only-term").exists()).await;
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert!(Instant::now() < cutoff);
        assert_eq!(child.exit.try_get(), None);
        let outcome = within("the exit", child.exit.wait()).await;
        assert!(Instant::now() >= cutoff, "killed before the cutoff");
        assert_eq!(outcome.signal, Some(9));
        guard.disarm();
    }

    #[tokio::test]
    async fn a_child_that_ends_on_the_shutdown_term_is_reaped_with_its_own_failure_at_once() {
        let mut root = tempfile::tempdir().unwrap();
        let work = Arc::new(SpawnWork::default());
        let cleanup = ReapOnFailure::new(&work, &mut root);
        let root = cleanup.root();
        let manager = LinuxHeldProcessManager::new(&fixture(), None, work.clone(), 1)
            .unwrap()
            .with_shutdown_grace(LATE_CUTOFF);
        cleanup.watch(&manager);
        let script = "trap 'exit 7' TERM; : > ready; i=0; \
                      while [ $i -lt 600 ]; do /bin/sleep 0.05; i=$((i+1)); done";
        let (guard, child) = released_sleeper(&manager, root.path(), script).await;
        until("the trap", || root.path().join("ready").exists()).await;
        let cutoff = manager.begin_shutdown_grace();
        work.seal();
        let outcome = within("the exit", child.exit.wait()).await;
        assert!(Instant::now() < cutoff - PROMPT);
        assert_eq!(outcome.code, Some(7));
        assert_eq!(
            guard.completion().unwrap().state(),
            Completion::Reaped(outcome)
        );
        within("admission to return", work.wait_idle()).await;
        assert_eq!(manager.slots.available_permits(), 1);
        guard.disarm();
    }

    #[tokio::test]
    async fn an_explicit_stop_during_the_shutdown_grace_cannot_move_the_cutoff_later() {
        let mut root = tempfile::tempdir().unwrap();
        let work = Arc::new(SpawnWork::default());
        let cleanup = ReapOnFailure::new(&work, &mut root);
        let root = cleanup.root();
        let manager = LinuxHeldProcessManager::new(&fixture(), None, work.clone(), 1)
            .unwrap()
            .with_shutdown_grace(Duration::from_secs(2));
        cleanup.watch(&manager);
        let (guard, child) = released_sleeper(&manager, root.path(), &resists("only")).await;
        let identity = guard.completion().unwrap().identity().clone();
        until("the trap", || root.path().join("only-ready").exists()).await;
        let cutoff = manager.begin_shutdown_grace();
        let stopped = within(
            "the stop",
            manager.stop_identified(&identity, Duration::from_secs(60)),
        )
        .await
        .unwrap();
        assert_eq!(stopped, IdentifiedStop::Stopped);
        assert!(Instant::now() >= cutoff);
        assert!(Instant::now() < cutoff + PROMPT);
        assert_eq!(child.exit.try_get().unwrap().signal, Some(9));
        guard.disarm();
    }

    #[tokio::test]
    async fn an_explicit_stop_during_the_shutdown_grace_keeps_its_shorter_deadline() {
        let mut root = tempfile::tempdir().unwrap();
        let work = Arc::new(SpawnWork::default());
        let cleanup = ReapOnFailure::new(&work, &mut root);
        let root = cleanup.root();
        let manager = LinuxHeldProcessManager::new(&fixture(), None, work.clone(), 1)
            .unwrap()
            .with_shutdown_grace(LATE_CUTOFF);
        cleanup.watch(&manager);
        let (guard, child) = released_sleeper(&manager, root.path(), &resists("only")).await;
        let identity = guard.completion().unwrap().identity().clone();
        until("the trap", || root.path().join("only-ready").exists()).await;
        let cutoff = manager.begin_shutdown_grace();
        work.seal();
        let stopped = within(
            "the stop",
            manager.stop_identified(&identity, Duration::from_millis(200)),
        )
        .await
        .unwrap();
        assert_eq!(stopped, IdentifiedStop::Stopped);
        assert!(Instant::now() < cutoff - PROMPT);
        assert_eq!(child.exit.try_get().unwrap().signal, Some(9));
        guard.disarm();
    }

    #[tokio::test]
    async fn a_shutdown_ends_an_unreleased_child_at_once_and_releases_no_other() {
        let mut root = tempfile::tempdir().unwrap();
        let work = Arc::new(SpawnWork::default());
        let cleanup = ReapOnFailure::new(&work, &mut root);
        let root = cleanup.root();
        let manager = LinuxHeldProcessManager::new(&fixture(), None, work.clone(), 2)
            .unwrap()
            .with_shutdown_grace(LATE_CUTOFF);
        cleanup.watch(&manager);
        let faults = manager.reap_faults();
        let _release = ReleaseOnFailure(faults.clone());
        let args = ["-c".into(), "printf ran > ran".into()];
        // The first child's reaper is held before it can look, so only the
        // release's own check stands between the shutdown and the child.
        faults.pause_settle(SettleStage::WhileLive);
        let racing = spawn(&manager, root.path(), "/bin/sh", &args, StdioMode::Ignore)
            .await
            .unwrap();
        until("the held reaper", || {
            faults.settle_paused_at() == Some(SettleStage::WhileLive)
        })
        .await;
        let waiting = spawn(&manager, root.path(), "/bin/sh", &args, StdioMode::Ignore)
            .await
            .unwrap();
        let waiting_identity = waiting.identity().clone();
        let cutoff = manager.begin_shutdown_grace();
        assert!(racing.release().is_err());
        faults.resume_reap();
        until("both reaps", || work.is_idle()).await;
        assert!(Instant::now() < cutoff - PROMPT);
        assert!(manager.observe(waiting_identity.pid).unwrap().is_none());
        assert!(waiting.release().is_err());
        assert_eq!(manager.slots.available_permits(), 2);
        // A launch after the shutdown began creates no child, sealed or not.
        assert!(!work.is_sealed());
        let started = manager.reap_faults().unproved().len();
        assert!(
            spawn(&manager, root.path(), "/bin/sh", &args, StdioMode::Ignore)
                .await
                .is_err()
        );
        assert_eq!(manager.reap_faults().unproved().len(), started);
        assert!(!root.path().join("ran").exists());
    }

    #[tokio::test]
    async fn an_inconclusive_wait_during_the_shutdown_grace_keeps_the_child_owned() {
        let mut root = tempfile::tempdir().unwrap();
        let work = Arc::new(SpawnWork::default());
        let cleanup = ReapOnFailure::new(&work, &mut root);
        let root = cleanup.root();
        let manager = LinuxHeldProcessManager::new(&fixture(), None, work.clone(), 1)
            .unwrap()
            .with_shutdown_grace(LATE_CUTOFF);
        cleanup.watch(&manager);
        let faults = manager.reap_faults();
        let _release = ReleaseOnFailure(faults.clone());
        let script = ": > ready; exec /bin/sleep 20";
        let (guard, child) = released_sleeper(&manager, root.path(), script).await;
        until("the child", || root.path().join("ready").exists()).await;
        faults.inject_inconclusive_wait();
        manager.begin_shutdown_grace();
        work.seal();
        until("the inconclusive observation", || {
            faults.inconclusive_wait_seen()
        })
        .await;
        let proof = guard.completion().unwrap();
        assert_eq!(proof.state(), Completion::Pending);
        assert_eq!(child.exit.try_get(), Some(ExitOutcome::default()));
        assert!(!work.is_idle());
        assert_eq!(manager.slots.available_permits(), 0);
        faults.resume_reap();
        let outcome = within("the proof", guard.prove_reap()).await.unwrap();
        assert_eq!(outcome.signal, Some(15));
        within("admission to return", work.wait_idle()).await;
        assert_eq!(manager.slots.available_permits(), 1);
    }

    #[tokio::test]
    async fn a_launch_record_tells_no_child_from_a_delivered_one() {
        let mut root = tempfile::tempdir().unwrap();
        let work = Arc::new(SpawnWork::default());
        let cleanup = ReapOnFailure::new(&work, &mut root);
        let root = cleanup.root();
        let manager = LinuxHeldProcessManager::new(&fixture(), None, work.clone(), 1).unwrap();
        cleanup.watch(&manager);
        let file = root.path().join("file");
        std::fs::write(&file, b"not a directory").unwrap();
        let refused = LaunchRecord::new();
        assert!(spawn_recorded(&manager, &file, &refused).await.is_err());
        assert_eq!(refused.state(), LaunchState::NeverLaunched);
        assert_eq!(
            refused.settle_within(Duration::from_millis(50)).await,
            LaunchSettlement::NoLaunch
        );
        let delivered = LaunchRecord::new();
        let held = spawn_recorded(&manager, root.path(), &delivered)
            .await
            .unwrap();
        let LaunchState::Launched { pid, .. } = delivered.state() else {
            panic!("a delivered child is recorded")
        };
        assert_eq!(pid, held.identity().pid);
        within("the abort", held.abort()).await.unwrap();
        assert!(matches!(
            within(
                "the delivered record",
                delivered.settle_within(Duration::from_secs(10))
            )
            .await,
            LaunchSettlement::Reaped(_)
        ));
        work.wait_idle().await;
    }

    /// The launch future's answer never waits for the reap of a child whose
    /// setup it refused. The reaper is held at an inconclusive wait, so the
    /// original proof stays Pending, nothing cancels the launch, and the
    /// refusal still comes back, bounded, with the record naming the same child.
    #[tokio::test]
    async fn native_setup_refusal_returns_while_its_original_proof_is_pending() {
        let mut root = tempfile::tempdir().unwrap();
        let work = Arc::new(SpawnWork::default());
        let cleanup = ReapOnFailure::new(&work, &mut root);
        let root = cleanup.root();
        let manager = LinuxHeldProcessManager::new(&fixture(), None, work.clone(), 1)
            .unwrap()
            .with_reap_return(Duration::from_millis(300));
        cleanup.watch(&manager);
        let faults = manager.reap_faults();
        faults.refuse_setup_once();
        faults.inject_inconclusive_wait();
        let record = LaunchRecord::new();
        let started = Instant::now();
        let failure = tokio::time::timeout(
            Duration::from_secs(5),
            spawn_recorded(&manager, root.path(), &record),
        )
        .await
        .expect("the refusal returns while the reaper is still held")
        .err()
        .expect("the setup was refused");
        assert!(started.elapsed() < Duration::from_secs(5));
        // The real refusal, in its own variant, and no claim about the child.
        assert!(
            matches!(
                &failure.error,
                Error::Domain(orch_domain::DomainError::Workspace { message, .. })
                    if message.contains("injected setup refusal")
            ),
            "{:?}",
            failure.error
        );
        assert_eq!(failure.evidence, None);
        assert!(LaunchRefused::of(&failure.into_error()).is_none());
        // The same child: named by the record, proof Pending, its admission
        // still held, and one native stop request so far.
        let LaunchState::Launched { pid, proof } = record.state() else {
            panic!("the thread recorded the child before it refused it")
        };
        assert_eq!(proof, Completion::Pending);
        until("the reaper's inconclusive wait", || {
            faults.inconclusive_wait_seen()
        })
        .await;
        assert!(!work.is_idle());
        assert_eq!(manager.slots.available_permits(), 0);
        assert_eq!(faults.signals_sent(), 1);
        assert_eq!(
            record.settlement(),
            LaunchSettlement::Uncertain {
                pid: Some(pid),
                state: Completion::Pending
            }
        );
        // Only after the return is the reaper let go: the same record proves
        // the same child, admission comes back, and nothing signals again.
        faults.resume_reap();
        let LaunchSettlement::Reaped(outcome) =
            within("the record", record.settle_within(Duration::from_secs(20))).await
        else {
            panic!("the original reaper proves the original child")
        };
        assert!(outcome.is_affirmed());
        for _ in 0..2 {
            assert!(matches!(
                record.settle_within(Duration::from_millis(50)).await,
                LaunchSettlement::Reaped(_)
            ));
        }
        work.wait_idle().await;
        assert_eq!(manager.slots.available_permits(), 1);
        assert_eq!(faults.signals_sent(), 1, "a retry sends no signal");
    }

    /// A refusal whose reap is already proven when it is read is marked, and a
    /// lost proof is not: the reply order changed, the evidence did not.
    #[tokio::test]
    async fn native_setup_refusal_is_marked_reaped_only_on_the_proof() {
        for lose in [false, true] {
            let mut root = tempfile::tempdir().unwrap();
            let work = Arc::new(SpawnWork::default());
            let cleanup = ReapOnFailure::new(&work, &mut root);
            let root = cleanup.root();
            let manager = LinuxHeldProcessManager::new(&fixture(), None, work.clone(), 1)
                .unwrap()
                .with_reap_return(Duration::from_secs(8));
            cleanup.watch(&manager);
            let faults = manager.reap_faults();
            faults.refuse_setup_once();
            if lose {
                faults.lose_proof();
            }
            let record = LaunchRecord::new();
            let failure = within(
                "the refusal",
                spawn_recorded(&manager, root.path(), &record),
            )
            .await
            .err()
            .expect("refused");
            if lose {
                assert_eq!(failure.evidence, None);
                assert!(matches!(
                    record.settlement(),
                    LaunchSettlement::Uncertain {
                        pid: Some(_),
                        state: Completion::Lost
                    }
                ));
            } else {
                assert_eq!(failure.evidence, Some(LaunchEvidence::LaunchedAndReaped));
                assert!(matches!(record.settlement(), LaunchSettlement::Reaped(_)));
                assert!(work.is_idle(), "the proof is published after admission");
            }
        }
    }

    /// With the native sender alive and the thread parked before it spawns
    /// anything, the caller's answer is its own deadline. The record is
    /// Possible until the thread says otherwise, and the thread, let go after
    /// the caller has returned, proves that it launched nothing.
    #[tokio::test]
    async fn native_open_pre_spawn_reply_times_out_and_record_resolves() {
        let mut root = tempfile::tempdir().unwrap();
        let work = Arc::new(SpawnWork::default());
        let cleanup = ReapOnFailure::new(&work, &mut root);
        let root = cleanup.root();
        let manager = LinuxHeldProcessManager::new(&fixture(), None, work.clone(), 1)
            .unwrap()
            .with_launch_bound(Duration::from_millis(400));
        cleanup.watch(&manager);
        let faults = manager.reap_faults();
        faults.pause_settle(SettleStage::BeforeSpawn);
        let record = LaunchRecord::new();
        let failure = tokio::time::timeout(
            Duration::from_secs(5),
            spawn_recorded(&manager, root.path(), &record),
        )
        .await
        .expect("the reply deadline bounds the launch")
        .err()
        .expect("no reply came");
        assert_eq!(faults.settle_paused_at(), Some(SettleStage::BeforeSpawn));
        assert!(failure.error.to_string().contains("reply deadline"));
        assert_eq!(failure.evidence, None, "a launch may still happen");
        assert_eq!(record.state(), LaunchState::Possible);
        assert_eq!(faults.launch_threads_started(), 1);
        assert_eq!(manager.hooks.pid.load(Ordering::SeqCst), 0);
        faults.resume_reap();
        assert_eq!(
            within(
                "the thread's proof",
                record.settle_within(Duration::from_secs(20))
            )
            .await,
            LaunchSettlement::NoLaunch,
            "the thread refused to spawn for a caller that had gone"
        );
        assert_eq!(manager.hooks.pid.load(Ordering::SeqCst), 0);
        work.wait_idle().await;
        assert_eq!(manager.slots.available_permits(), 1);
    }

    /// The same deadline after the child exists, the native sender still alive:
    /// the record names the original child with its proof Pending, and the
    /// caller that went away asked its thread to stop it, so the same proof
    /// arrives.
    #[tokio::test]
    async fn native_open_after_spawn_reply_times_out_retaining_original_proof() {
        let mut root = tempfile::tempdir().unwrap();
        let work = Arc::new(SpawnWork::default());
        let cleanup = ReapOnFailure::new(&work, &mut root);
        let root = cleanup.root();
        let manager = LinuxHeldProcessManager::new(&fixture(), None, work.clone(), 1)
            .unwrap()
            .with_launch_bound(Duration::from_millis(400));
        cleanup.watch(&manager);
        let faults = manager.reap_faults();
        faults.pause_settle(SettleStage::AfterSpawn);
        let record = LaunchRecord::new();
        let failure = tokio::time::timeout(
            Duration::from_secs(5),
            spawn_recorded(&manager, root.path(), &record),
        )
        .await
        .expect("the reply deadline bounds the launch")
        .err()
        .expect("no reply came");
        assert_eq!(faults.settle_paused_at(), Some(SettleStage::AfterSpawn));
        assert!(failure.error.to_string().contains("reply deadline"));
        assert_eq!(failure.evidence, None);
        let LaunchState::Launched { pid, proof } = record.state() else {
            panic!("the child exists and is recorded")
        };
        assert_eq!(proof, Completion::Pending);
        assert!(!work.is_idle());
        faults.resume_reap();
        let LaunchSettlement::Reaped(_) =
            within("the record", record.settle_within(Duration::from_secs(20))).await
        else {
            panic!("the original child is reaped by its own reaper")
        };
        assert_eq!(manager.hooks.pid.load(Ordering::SeqCst), pid);
        work.wait_idle().await;
    }

    /// A launch queued at its work admission has no thread and no sender. Drop
    /// is the only thing that can end it, and it is positive evidence of no
    /// launch, with its capacity returned; the deadline is the same evidence.
    #[tokio::test]
    async fn native_work_admission_drop_and_deadline_prove_no_launch_before_any_thread() {
        let mut root = tempfile::tempdir().unwrap();
        let work = Arc::new(SpawnWork::default());
        let cleanup = ReapOnFailure::new(&work, &mut root);
        let root = cleanup.root();
        let manager = LinuxHeldProcessManager::new(&fixture(), None, work.clone(), 1)
            .unwrap()
            .with_launch_bound(Duration::from_millis(400));
        cleanup.watch(&manager);
        let faults = manager.reap_faults();
        let saturation = manager.saturate_work().await;
        assert!(saturation.slots() > 0);
        // Dropped while queued.
        let record = LaunchRecord::new();
        {
            let mut launch = Box::pin(spawn_recorded(&manager, root.path(), &record));
            tokio::select! {
                _ = &mut launch => panic!("a saturated launch must not answer"),
                _ = until("the launch to queue at its work admission", || {
                    faults.launches_awaiting_work() == 1
                }) => {}
            }
            assert_eq!(record.state(), LaunchState::Possible);
            assert_eq!(faults.launch_threads_started(), 0);
            assert_eq!(manager.slots.available_permits(), 0);
        }
        assert_eq!(record.state(), LaunchState::NeverLaunched);
        assert_eq!(faults.launches_awaiting_work(), 0);
        assert_eq!(faults.launch_threads_started(), 0);
        assert_eq!(manager.slots.available_permits(), 1);
        // Timed out while queued, the token of nothing open: the deadline.
        let record = LaunchRecord::new();
        let failure = tokio::time::timeout(
            Duration::from_secs(5),
            spawn_recorded(&manager, root.path(), &record),
        )
        .await
        .expect("the admission deadline bounds the queue")
        .err()
        .expect("never admitted");
        assert!(failure.error.to_string().contains("admission deadline"));
        assert_eq!(failure.evidence, Some(LaunchEvidence::NeverLaunched));
        assert_eq!(record.state(), LaunchState::NeverLaunched);
        assert_eq!(faults.launch_threads_started(), 0);
        assert_eq!(manager.hooks.pid.load(Ordering::SeqCst), 0);
        assert_eq!(manager.slots.available_permits(), 1);
        drop(saturation);
        work.wait_idle().await;
    }

    /// The publication latch holds the original proof Pending through the last
    /// owner of the test, whichever path settles: the admission is already
    /// returned, nothing resumes it but the harness, and its watchdog expiring
    /// is a lost proof, never a late reap.
    #[tokio::test]
    async fn a_publication_latch_holds_the_proof_after_admission_returns_until_released() {
        let mut root = tempfile::tempdir().unwrap();
        let work = Arc::new(SpawnWork::default());
        let cleanup = ReapOnFailure::new(&work, &mut root);
        let root = cleanup.root();
        let manager = LinuxHeldProcessManager::new(&fixture(), None, work.clone(), 1)
            .unwrap()
            .with_reap_return(Duration::from_millis(300));
        cleanup.watch(&manager);
        let faults = manager.reap_faults();
        // The setup refusal path.
        let latch = faults.arm_publication_latch();
        let _unwind = latch.release_on_drop();
        faults.refuse_setup_once();
        let record = LaunchRecord::new();
        let failure = within(
            "the refusal",
            spawn_recorded(&manager, root.path(), &record),
        )
        .await
        .err()
        .expect("refused");
        assert_eq!(failure.evidence, None);
        until("the reaper to reach the latch", || latch.arrived()).await;
        faults.resume_reap(); // the resume flag is not the latch
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(work.is_idle(), "admission returned before the publication");
        assert_eq!(manager.slots.available_permits(), 1);
        assert!(matches!(
            record.settlement(),
            LaunchSettlement::Uncertain {
                state: Completion::Pending,
                ..
            }
        ));
        latch.release();
        assert!(matches!(
            within("the record", record.settle_within(Duration::from_secs(20))).await,
            LaunchSettlement::Reaped(_)
        ));
        // The supervised path.
        let latch = faults.arm_publication_latch();
        let _unwind = latch.release_on_drop();
        let held = spawn(
            &manager,
            root.path(),
            "/bin/sh",
            &["-c".into(), "exec sleep 20".into()],
            StdioMode::Ignore,
        )
        .await
        .unwrap();
        let identity = held.identity().clone();
        let error = within("the abort", held.abort()).await.unwrap_err();
        let unresolved = ReapUnresolved::of(&error).expect("typed unresolved");
        assert_eq!(unresolved.state, Completion::Pending);
        until("the supervised reaper to reach the latch", || {
            latch.arrived()
        })
        .await;
        assert!(work.is_idle());
        assert_eq!(unresolved.completion().state(), Completion::Pending);
        latch.release();
        let outcome = unresolved
            .prove_within(Duration::from_secs(20))
            .await
            .expect("the same child's proof");
        assert!(outcome.is_affirmed());
        assert_eq!(identity, *unresolved.completion().identity());
        // A watchdog that gives up publishes nothing.
        let latch = faults.arm_publication_latch_for(Duration::from_millis(200));
        let held = spawn(
            &manager,
            root.path(),
            "/bin/sh",
            &["-c".into(), "exec sleep 20".into()],
            StdioMode::Ignore,
        )
        .await
        .unwrap();
        let error = within("the abort", held.abort()).await.unwrap_err();
        let unresolved = ReapUnresolved::of(&error).expect("typed unresolved");
        until("the watchdog", || latch.expired()).await;
        let late = unresolved
            .prove_within(Duration::from_secs(5))
            .await
            .unwrap_err();
        assert_eq!(
            ReapUnresolved::of(&late).expect("typed").state,
            Completion::Lost,
            "an expired latch is a lost proof, never a late reap"
        );
    }

    /// A root that cannot be confirmed stays, named, whatever its rename does.
    #[test]
    fn an_unconfirmed_root_is_retained_when_its_rename_fails() {
        let parent = tempfile::tempdir().unwrap();
        let mut root = tempfile::tempdir_in(parent.path()).unwrap();
        let original = root.path().to_owned();
        std::fs::write(original.join("child-cwd-marker"), b"").unwrap();
        let message = retain_root(&mut root, |_, _| {
            Err(std::io::Error::from(std::io::ErrorKind::PermissionDenied))
        });
        assert!(message.contains("retained in place"), "{message}");
        assert!(message.contains(&format!("{original:?}")), "{message}");
        drop(root);
        assert!(original.join("child-cwd-marker").is_file());
    }
}
