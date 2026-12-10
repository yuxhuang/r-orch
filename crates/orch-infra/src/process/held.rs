//! Linux parent of the private installed-image held launch exchange.

use std::collections::BTreeMap;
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
use std::sync::{Arc, Mutex, Weak};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use nix::errno::Errno;
use nix::fcntl::{FcntlArg, OFlag, fcntl};
use orch_core::error::{Error, Result};
use orch_core::process::{
    EnvInheritance, ExitOutcome, ExitSignal, HeldChild, HeldEntry, HeldOwner, HeldProcessManager,
    HeldSpawn, IdentifiedStop, ProcessIdentity, ProcessStart, REMOTE_ENV_PASSTHROUGH,
    SpawnReservation, SpawnedChild, StdioMode, secret_env_names,
};
use orch_core::process::{ProcessManager, Signal};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, oneshot};

use super::gate::{SpawnWork, work::WorkLease};
use super::manager::EnvSnapshot;

const DEADLINE: Duration = Duration::from_secs(10);
const TICK: Duration = Duration::from_millis(5);
type Registry = Arc<Mutex<BTreeMap<u32, Weak<Control>>>>;

/// Explicitly supplied installed image and launch budget. No PATH discovery or
/// immediate-spawn fallback. This remains inactive until lifecycle assembly.
pub struct LinuxHeldProcessManager {
    image: Arc<File>,
    environment: Option<EnvSnapshot>,
    work: Arc<SpawnWork>,
    slots: Arc<Semaphore>,
    children: Registry,
    capacity: usize,
    #[cfg(test)]
    hooks: Arc<Hooks>,
}

impl LinuxHeldProcessManager {
    /// Retain cleanup across a release/delivery transaction. Assembly disarms
    /// only after ordinary supervision accepts the exact child's handle.
    fn owned_control(&self, identity: &ProcessIdentity) -> Result<Arc<Control>> {
        let control = self
            .children
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(&identity.pid)
            .and_then(Weak::upgrade)
            .ok_or_else(|| Error::other("held child is not owned"))?;
        if control
            .identity
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .as_ref()
            != Some(identity)
        {
            return Err(Error::other("held child identity differs"));
        }
        Ok(control)
    }
    pub fn retain_child(&self, identity: &ProcessIdentity) -> Result<ReleasedChildGuard> {
        Ok(ReleasedChildGuard {
            control: Some(self.owned_control(identity)?),
        })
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
            #[cfg(test)]
            hooks: Arc::default(),
        })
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
    fail_wait: AtomicBool,
    wait_failed: AtomicBool,
    resume_reap: AtomicBool,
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
    exit: ExitSignal,
    identity: Mutex<Option<ProcessIdentity>>,
}
impl Control {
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
    fn check(&self, work: &SpawnWork) -> Result<()> {
        if self.aborted.load(Ordering::SeqCst) || work.is_sealed() {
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
        mut admission: Box<dyn SpawnReservation>,
        request: HeldSpawn<'_>,
    ) -> Result<HeldChild> {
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
        let owned_work = self
            .work
            .enter()
            .await
            .ok_or_else(|| Error::other("held launch admission closed"))?;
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
        let image = self.image.clone();
        let work = self.work.clone();
        let children = self.children.clone();
        let (notify, exit) = ExitSignal::channel();
        let control = Arc::new(Control {
            transition: Mutex::new(()),
            stop: Mutex::new(None),
            signal: Mutex::new(None),
            signal_closed: AtomicBool::new(false),
            aborted: AtomicBool::new(false),
            released: AtomicBool::new(false),
            exit,
            identity: Mutex::new(None),
        });
        let mut cancel = CancelOnDrop(Some(control.clone()));
        let (send, receive) = oneshot::channel();
        let handle = tokio::runtime::Handle::current();
        let thread_control = control.clone();
        #[cfg(test)]
        let hooks = self.hooks.clone();
        // Library-first exemption: the frozen installed-image exchange and its
        // ownership phases are specific to this port; std owns spawn and wait.
        std::thread::Builder::new()
            .name("held-launch".into())
            .spawn(move || {
                let _context = handle.enter();
                let mut resources = Resources {
                    slot: Some(slot),
                    lease: Some(owned_work),
                };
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
                        drop(resources);
                        let _ = send.send(Err(error));
                        return;
                    }
                };
                let pid = child.id();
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
                let prepared = prepare(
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
                );
                match prepared {
                    Ok(owner) => {
                        children
                            .lock()
                            .unwrap_or_else(|e| e.into_inner())
                            .insert(pid, Arc::downgrade(&thread_control));
                        let _ = send.send(Ok(HeldChild::new(Box::new(owner))));
                    }
                    Err(error) => {
                        thread_control.signal_closed.store(true, Ordering::SeqCst);
                        kill_owned(&mut child);
                        let status = definitive_wait(
                            &mut child,
                            None,
                            &notify,
                            #[cfg(test)]
                            &hooks,
                        );
                        drop(resources);
                        {
                            #[cfg(test)]
                            {
                                *hooks.reaped.lock().unwrap() = Some(outcome(status));
                            }
                            notify.notify(outcome(status));
                        }
                        let _ = send.send(Err(error));
                        return;
                    }
                }
                let mut term_deadline = None;
                let status = loop {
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
                        signal_child(&child, signal);
                    }
                    if let Some(grace) = thread_control
                        .stop
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .take()
                    {
                        signal_child(&child, Signal::Term);
                        let end = Instant::now() + grace;
                        term_deadline =
                            Some(term_deadline.map_or(end, |old: Instant| old.min(end)));
                    }
                    if term_deadline.is_some_and(|end| Instant::now() >= end) {
                        thread_control.cancel();
                    }
                    if thread_control.check(&work).is_err() {
                        {
                            let _transition = thread_control
                                .transition
                                .lock()
                                .unwrap_or_else(|e| e.into_inner());
                            thread_control.signal_closed.store(true, Ordering::SeqCst);
                        }
                        kill_owned(&mut child);
                        break child.wait();
                    }
                    let waited = {
                        let _transition = thread_control
                            .transition
                            .lock()
                            .unwrap_or_else(|e| e.into_inner());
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
                    #[cfg(test)]
                    &hooks,
                );
                {
                    let mut registry = children.lock().unwrap_or_else(|e| e.into_inner());
                    if registry
                        .get(&pid)
                        .and_then(Weak::upgrade)
                        .is_some_and(|owner| Arc::ptr_eq(&owner, &thread_control))
                    {
                        registry.remove(&pid);
                    }
                }
                drop(resources);
                {
                    #[cfg(test)]
                    {
                        *hooks.reaped.lock().unwrap() = Some(outcome(status));
                    }
                    notify.notify(outcome(status));
                }
            })
            .map_err(io_error)?;
        let result = receive
            .await
            .map_err(|_| Error::other("held worker exited"))?;
        if result.is_ok() {
            cancel.0.take();
        } // ownership moves to HeldOwner
        result
    }

    fn observe(&self, pid: u32) -> Result<Option<ProcessStart>> {
        kernel_start(pid)
    }

    async fn stop_identified(
        &self,
        identity: &ProcessIdentity,
        grace: Duration,
    ) -> Result<IdentifiedStop> {
        let owned = self
            .children
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(&identity.pid)
            .and_then(Weak::upgrade);
        let observed = self.observe(identity.pid)?;
        if observed
            .as_ref()
            .is_some_and(|start| start != &identity.start)
        {
            return Ok(IdentifiedStop::Replaced);
        }
        let Some(control) = owned else {
            return if observed.is_none() {
                Ok(IdentifiedStop::NotRunning)
            } else {
                Err(Error::other("cannot safely stop an unowned process"))
            };
        };
        if control
            .identity
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .as_ref()
            != Some(identity)
        {
            return Ok(IdentifiedStop::Replaced);
        }
        control.request_stop(grace);
        let status = control.exit.wait().await;
        if status.code.is_none() && status.signal.is_none() {
            return Err(Error::other("child reap unresolved; admission retained"));
        }
        Ok(IdentifiedStop::Stopped)
    }
}

/// Assembly's cleanup owner during released-child delivery. Its synchronous
/// Drop wakes the independent native reaper; it needs no async runtime to kill.
pub struct ReleasedChildGuard {
    control: Option<Arc<Control>>,
}
impl ReleasedChildGuard {
    pub fn disarm(mut self) {
        self.control.take();
    }
    pub async fn abort(self) -> Result<()> {
        let exit = self
            .control
            .as_ref()
            .ok_or_else(|| Error::other("child guard disarmed"))?
            .exit
            .clone();
        drop(self);
        let status = exit.wait().await;
        if status.code.is_none() && status.signal.is_none() {
            return Err(Error::other("child reap unavailable"));
        }
        Ok(())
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
        let status = self.control.exit.wait().await;
        if status.code.is_none() && status.signal.is_none() {
            tracing::error!(pid, "owned stop unresolved; admission retained");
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
fn signal_child(child: &Child, signal: Signal) {
    let signal = match signal {
        Signal::Term => nix::sys::signal::Signal::SIGTERM,
        Signal::Kill => nix::sys::signal::Signal::SIGKILL,
        Signal::Int => nix::sys::signal::Signal::SIGINT,
        Signal::Hup => nix::sys::signal::Signal::SIGHUP,
    };
    let pid = child.id() as i32;
    if nix::sys::signal::kill(nix::unistd::Pid::from_raw(-pid), signal).is_err() {
        let _ = nix::sys::signal::kill(nix::unistd::Pid::from_raw(pid), signal);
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
    #[cfg(test)] hooks: &Hooks,
) -> std::process::ExitStatus {
    let mut status = initial.unwrap_or_else(|| child.wait());
    #[cfg(test)]
    if hooks.fail_wait.swap(false, Ordering::SeqCst) {
        status = Err(std::io::Error::other("injected wait failure"));
    }
    loop {
        match status {
            Ok(status) => return status,
            Err(error) => {
                // An inconclusive wait never discharges ownership or admission.
                // Do not signal this numeric PID again: an outside reaper may
                // have consumed it. Retain the Child and retry only wait.
                tracing::error!(pid=child.id(),error=%error,"child reap unresolved; retaining admission");
                notifier.notify(ExitOutcome::default());
                #[cfg(test)]
                {
                    hooks.wait_failed.store(true, Ordering::SeqCst);
                    while !hooks.resume_reap.load(Ordering::SeqCst) {
                        std::thread::sleep(TICK);
                    }
                }
                std::thread::sleep(Duration::from_millis(100));
                status = child.wait();
            }
        }
    }
}

fn outcome(status: std::process::ExitStatus) -> ExitOutcome {
    ExitOutcome {
        code: status.code(),
        signal: status.signal(),
    }
}
fn kill_owned(child: &mut Child) {
    // The worker owns the unreaped Child. Its PID cannot be reused before wait.
    let pid = child.id() as i32;
    let _ = nix::sys::signal::kill(
        nix::unistd::Pid::from_raw(-pid),
        nix::sys::signal::Signal::SIGKILL,
    );
    let _ = child.kill();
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
    async fn abort(self: Box<Self>) -> Result<()> {
        self.control.cancel();
        let exit = self.control.exit.clone();
        drop(self);
        let result = exit.wait().await;
        if result.code.is_none() && result.signal.is_none() {
            return Err(Error::other("held reap not confirmed"));
        }
        Ok(())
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
    })
}
fn kernel_start(pid: u32) -> Result<Option<ProcessStart>> {
    if pid == 0 || pid > i32::MAX as u32 {
        return Ok(None);
    }
    kernel_start_from_stat(std::fs::read(format!("/proc/{pid}/stat")))
}

fn kernel_start_from_stat(stat: std::io::Result<Vec<u8>>) -> Result<Option<ProcessStart>> {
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
    let boot = std::fs::read_to_string("/proc/sys/kernel/random/boot_id").map_err(io_error)?;
    Ok(Some(ProcessStart::from_recorded(&format!(
        "linux:{}:{ticks}",
        boot.trim()
    ))?))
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

    struct ReapOnFailure(Arc<SpawnWork>);
    impl Drop for ReapOnFailure {
        fn drop(&mut self) {
            self.0.seal();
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
        let root = tempfile::tempdir().unwrap();
        let work = std::sync::Arc::new(super::super::gate::SpawnWork::default());
        let _cleanup = ReapOnFailure(work.clone());
        let manager = LinuxHeldProcessManager::new(&fixture(), None, work.clone(), 1).unwrap();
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

    #[tokio::test]
    async fn observation_preserves_owned_identity_after_opaque_comm_change() {
        use tokio::io::AsyncWriteExt;

        let root = tempfile::tempdir().unwrap();
        let work = Arc::new(SpawnWork::default());
        let _cleanup = ReapOnFailure(work.clone());
        let snapshot = EnvSnapshot {
            base: Vec::new(),
            forced: Vec::new(),
        };
        let manager =
            LinuxHeldProcessManager::new(&fixture(), Some(snapshot), work.clone(), 1).unwrap();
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
        let root = tempfile::tempdir().unwrap();
        let work = Arc::new(SpawnWork::default());
        let _cleanup = ReapOnFailure(work.clone());
        let mut manager = LinuxHeldProcessManager::new(&fixture(), None, work.clone(), 1).unwrap();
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
        let root = tempfile::tempdir().unwrap();
        let work = Arc::new(SpawnWork::default());
        let _cleanup = ReapOnFailure(work.clone());
        let manager = LinuxHeldProcessManager::new(&fixture(), None, work.clone(), 1).unwrap();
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
        let root = tempfile::tempdir().unwrap();
        let work = Arc::new(SpawnWork::default());
        let _cleanup = ReapOnFailure(work.clone());
        let manager =
            LinuxHeldProcessManager::new(&fixture(), Some(EnvSnapshot::default()), work.clone(), 1)
                .unwrap();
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
        let root = tempfile::tempdir().unwrap();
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
        let _cleanup = ReapOnFailure(work.clone());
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
        let root = tempfile::tempdir().unwrap();
        let work = Arc::new(SpawnWork::default());
        let _cleanup = ReapOnFailure(work.clone());
        let mut manager = LinuxHeldProcessManager::new(&fixture(), None, work.clone(), 1).unwrap();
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
        let root = tempfile::tempdir().unwrap();
        let work = Arc::new(SpawnWork::default());
        let _cleanup = ReapOnFailure(work.clone());
        let manager = LinuxHeldProcessManager::new(&fixture(), None, work.clone(), 1).unwrap();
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
    async fn native_parent_fixture() {
        let Some(root) = std::env::var_os("ORCH_HELD_FIXTURE_ROOT") else {
            return;
        };
        let root = std::path::PathBuf::from(root);
        let phase = std::env::var("ORCH_HELD_FIXTURE_PHASE").unwrap();
        let work = Arc::new(SpawnWork::default());
        let _cleanup = ReapOnFailure(work.clone());
        let mut manager = LinuxHeldProcessManager::new(&fixture(), None, work, 1).unwrap();
        manager.hooks = Arc::new(Hooks {
            keep_duplicate: true,
            delay: if phase == "setup" {
                Duration::from_millis(1300)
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
            tokio::time::timeout(Duration::from_secs(5), async {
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
            .arg("15")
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
        tokio::time::sleep(Duration::from_secs(10)).await;
        drop(held);
        let _ = holder.kill();
        let _ = holder.wait();
    }

    #[test]
    fn native_parent_loss_reaps_with_duplicate_writer_during_setup_and_held_barriers() {
        let root = tempfile::tempdir().unwrap();
        let script = r#"import ctypes,json,os,signal,subprocess,sys,time
assert ctypes.CDLL(None,use_errno=True).prctl(36,1,0,0,0)==0
exe,base=sys.argv[1:]
for phase in ['setup','held','recorded']:
 path=os.path.join(base,phase);os.mkdir(path)
 env=dict(ORCH_HELD_FIXTURE_ROOT=path,ORCH_HELD_FIXTURE_PHASE=phase,TMPDIR=path)
 parent=subprocess.Popen([exe,'--exact','process::held::tests::native_parent_fixture','--nocapture'],env=env,stdout=subprocess.PIPE,stderr=subprocess.PIPE)
 record=None
 try:
  end=time.monotonic()+8
  while not os.path.exists(os.path.join(path,'state.json')):
   assert time.monotonic()<end, ('fixture setup timed out',parent.poll())
   time.sleep(.005)
  record=json.load(open(os.path.join(path,'state.json')))
  parent.kill();parent.communicate(timeout=3)
  start=time.monotonic();status=None
  while time.monotonic()-start<2:
   pid,status=os.waitpid(record['child'],os.WNOHANG)
   if pid: break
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
        let root = tempfile::tempdir().unwrap();
        let work = Arc::new(SpawnWork::default());
        let _cleanup = ReapOnFailure(work.clone());
        let mut manager = LinuxHeldProcessManager::new(&fixture(), None, work.clone(), 1).unwrap();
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
        let root = tempfile::tempdir().unwrap();
        let work = Arc::new(SpawnWork::default());
        let _cleanup = ReapOnFailure(work.clone());
        let manager = LinuxHeldProcessManager::new(&fixture(), None, work.clone(), 1).unwrap();
        let held = spawn(&manager, root.path(), "/bin/true", &[], StdioMode::Ignore)
            .await
            .unwrap();
        let identity = held.identity().clone();
        manager.hooks.fail_wait.store(true, Ordering::SeqCst);
        assert!(
            tokio::time::timeout(
                Duration::from_secs(3),
                manager.stop_identified(&identity, Duration::ZERO)
            )
            .await
            .unwrap()
            .is_err()
        );
        assert!(manager.hooks.wait_failed.load(Ordering::SeqCst));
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
                .get(&identity.pid)
                .and_then(Weak::upgrade)
                .is_some()
        );
        manager.hooks.resume_reap.store(true, Ordering::SeqCst);
        tokio::time::timeout(Duration::from_secs(3), work.wait_idle())
            .await
            .unwrap();
        assert_eq!(manager.slots.available_permits(), 1);
        drop(held);
    }
    #[tokio::test]
    async fn cancelled_abort_future_keeps_native_reap_ownership() {
        let root = tempfile::tempdir().unwrap();
        let work = Arc::new(SpawnWork::default());
        let _cleanup = ReapOnFailure(work.clone());
        let manager = LinuxHeldProcessManager::new(&fixture(), None, work.clone(), 1).unwrap();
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
        let root = tempfile::tempdir().unwrap();
        let work = Arc::new(SpawnWork::default());
        let _cleanup = ReapOnFailure(work.clone());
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
        let root = tempfile::tempdir().unwrap();
        let work = Arc::new(SpawnWork::default());
        let _cleanup = ReapOnFailure(work.clone());
        let manager = LinuxHeldProcessManager::new(&fixture(), None, work.clone(), 2).unwrap();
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
        let root = tempfile::tempdir().unwrap();
        let work = Arc::new(SpawnWork::default());
        let _cleanup = ReapOnFailure(work.clone());
        let manager = LinuxHeldProcessManager::new(&fixture(), None, work.clone(), 2).unwrap();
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
}
