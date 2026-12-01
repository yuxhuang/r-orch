//! A process manager that spawns nothing, but still drives a child's streams.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::io;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::Duration;

use async_trait::async_trait;
use tokio::io::AsyncWrite;

use crate::error::Result;
use crate::process::{
    ChildReader, ChildWriter, EnvInheritance, ExitOutcome, ExitSignal, HeldChild, HeldEntry,
    HeldOwner, HeldProcessManager, HeldSpawn, IdentifiedStop, ProcessIdentity, ProcessManager,
    ProcessStart, Signal, SpawnOptions, SpawnReservation, SpawnedChild, StdioMode,
};
use crate::test_support::recorder::Recorder;

/// The pid the fake process manager hands back.
pub const FAKE_PID: u32 = 12345;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FakeProcessManagerCall {
    IsAlive(u32),
    Kill(u32, Signal),
    KillWithGrace(u32, Duration),
    Spawn {
        command: String,
        args: Vec<String>,
        cwd: String,
    },
}

/// `is_alive` answers `true` for everything by default.
/// Call [`FakeProcessManager::set_dead`] to make specific pids look exited, or
/// [`FakeProcessManager::set_all_dead`] to flip the default.
#[derive(Debug, Clone)]
pub struct FakeProcessManager {
    pid: u32,
    alive_by_default: Arc<AtomicBool>,
    dead_pids: Arc<Mutex<HashSet<u32>>>,
    /// The outcome every spawned child's [`ExitSignal`] resolves to.
    exit: ExitOutcome,
    /// Bytes the next spawned child writes to stdout, then EOF.
    stdout: Arc<Mutex<Vec<u8>>>,
    /// Bytes the next spawned child writes to stderr, then EOF.
    stderr: Arc<Mutex<Vec<u8>>>,
    /// Everything written to the children's stdin, in order.
    stdin: Arc<Mutex<Vec<u8>>>,
    pub calls: Recorder<FakeProcessManagerCall>,
}

impl Default for FakeProcessManager {
    fn default() -> Self {
        FakeProcessManager::new()
    }
}

impl FakeProcessManager {
    pub fn new() -> Self {
        FakeProcessManager {
            pid: FAKE_PID,
            alive_by_default: Arc::new(AtomicBool::new(true)),
            dead_pids: Arc::new(Mutex::new(HashSet::new())),
            exit: ExitOutcome {
                code: Some(0),
                signal: None,
            },
            stdout: Arc::new(Mutex::new(Vec::new())),
            stderr: Arc::new(Mutex::new(Vec::new())),
            stdin: Arc::new(Mutex::new(Vec::new())),
            calls: Recorder::new(),
        }
    }

    pub fn with_pid(mut self, pid: u32) -> Self {
        self.pid = pid;
        self
    }

    pub fn with_exit(mut self, exit: ExitOutcome) -> Self {
        self.exit = exit;
        self
    }

    /// Script the child's stdout.
    pub fn with_stdout(self, bytes: impl Into<Vec<u8>>) -> Self {
        self.set_stdout(bytes);
        self
    }

    /// Script the child's stdout as newline-terminated lines — the JSONL
    /// shape every adapter but `shell` and `antigravity` reads.
    pub fn with_stdout_lines<I, S>(self, lines: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: AsRef<str>,
    {
        let mut joined = String::new();
        for line in lines {
            joined.push_str(line.as_ref());
            joined.push('\n');
        }
        self.with_stdout(joined)
    }

    /// Script the child's stderr.
    pub fn with_stderr(self, bytes: impl Into<Vec<u8>>) -> Self {
        self.set_stderr(bytes);
        self
    }

    pub fn set_stdout(&self, bytes: impl Into<Vec<u8>>) {
        *self.stdout.lock().unwrap_or_else(|e| e.into_inner()) = bytes.into();
    }

    pub fn set_stderr(&self, bytes: impl Into<Vec<u8>>) {
        *self.stderr.lock().unwrap_or_else(|e| e.into_inner()) = bytes.into();
    }

    /// Everything written to the children's stdin, which is how the two stdin
    /// protocols (codex's single write, pi's JSONL frame) are asserted.
    pub fn stdin_bytes(&self) -> Vec<u8> {
        self.stdin.lock().unwrap_or_else(|e| e.into_inner()).clone()
    }

    pub fn stdin_text(&self) -> String {
        String::from_utf8_lossy(&self.stdin_bytes()).into_owned()
    }

    /// The captured stdin, waiting for the writer to get there.
    ///
    /// An adapter writes stdin from a spawned task — `execute` is sync and a
    /// long prompt can block on a full pipe — so a read taken immediately
    /// after `execute` races it. This yields until something arrives (or the
    /// bound is hit, which fails the assertion that follows rather than
    /// hanging).
    pub async fn stdin_written(&self) -> String {
        for _ in 0..1_000 {
            let written = self.stdin_text();
            if !written.is_empty() {
                return written;
            }
            tokio::task::yield_now().await;
        }
        String::new()
    }

    /// The pid `spawn` reports.
    pub fn pid(&self) -> u32 {
        self.pid
    }

    /// Make one pid look exited — the crash-recovery and zombie-reconcile
    /// tests turn on this.
    pub fn set_dead(&self, pid: u32) {
        self.dead_pids
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(pid);
    }

    pub fn set_alive(&self, pid: u32) {
        self.dead_pids
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&pid);
    }

    /// Flip the default so unknown pids look exited.
    pub fn set_all_dead(&self, all_dead: bool) {
        self.alive_by_default.store(!all_dead, Ordering::SeqCst);
    }

    /// Pids passed to `kill`, in order.
    pub fn killed(&self) -> Vec<(u32, Signal)> {
        self.calls
            .calls()
            .into_iter()
            .filter_map(|call| match call {
                FakeProcessManagerCall::Kill(pid, signal) => Some((pid, signal)),
                _ => None,
            })
            .collect()
    }

    /// Pids passed to `kill_with_grace`, in order.
    pub fn killed_with_grace(&self) -> Vec<(u32, Duration)> {
        self.calls
            .calls()
            .into_iter()
            .filter_map(|call| match call {
                FakeProcessManagerCall::KillWithGrace(pid, grace) => Some((pid, grace)),
                _ => None,
            })
            .collect()
    }

    /// The argv of every `spawn`, in order.
    pub fn spawned(&self) -> Vec<(String, Vec<String>)> {
        self.calls
            .calls()
            .into_iter()
            .filter_map(|call| match call {
                FakeProcessManagerCall::Spawn { command, args, .. } => Some((command, args)),
                _ => None,
            })
            .collect()
    }
}

#[async_trait]
impl ProcessManager for FakeProcessManager {
    fn is_alive(&self, pid: u32) -> bool {
        self.calls.record(FakeProcessManagerCall::IsAlive(pid));
        if self
            .dead_pids
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .contains(&pid)
        {
            return false;
        }
        self.alive_by_default.load(Ordering::SeqCst)
    }

    fn kill(&self, pid: u32, signal: Signal) {
        self.calls.record(FakeProcessManagerCall::Kill(pid, signal));
        self.set_dead(pid);
    }

    async fn kill_with_grace(&self, pid: u32, grace: Duration) {
        self.calls
            .record(FakeProcessManagerCall::KillWithGrace(pid, grace));
        self.set_dead(pid);
    }

    fn spawn(&self, command: &str, args: &[String], opts: SpawnOptions) -> Result<SpawnedChild> {
        self.calls.record(FakeProcessManagerCall::Spawn {
            command: command.to_owned(),
            args: args.to_vec(),
            cwd: opts.cwd.to_string_lossy().into_owned(),
        });
        let stdout = self
            .stdout
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        let stderr = self
            .stderr
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        Ok(SpawnedChild {
            pid: self.pid,
            // Scripted in-memory pipes: an empty one is simply a child that
            // said nothing and exited (Amendment 1).
            stdout: Some(Box::new(io::Cursor::new(stdout)) as ChildReader),
            stderr: Some(Box::new(io::Cursor::new(stderr)) as ChildReader),
            // `Ignore` means /dev/null for the real manager, so there is no
            // writer to hand back.
            stdin: match opts.stdin {
                StdioMode::Ignore => None,
                StdioMode::Pipe => {
                    Some(Box::new(CaptureWriter(Arc::clone(&self.stdin))) as ChildWriter)
                }
            },
            exit: ExitSignal::resolved(self.exit),
        })
    }
}

/// Stands in for a child's stdin by appending to a shared buffer.
/// Deterministic held child producer. It never creates or signals an OS process.
/// Access through `test_support::process`; the v1 fake remains unchanged.
#[derive(Clone, Default)]
pub struct FakeHeldProcessManager {
    state: Arc<Mutex<FakeHeldProcesses>>,
    stdout: Vec<u8>,
    stdin: Arc<Mutex<Vec<u8>>>,
    capacity: Option<usize>,
    prepare_barrier: Option<Arc<tokio::sync::Notify>>,
}

#[derive(Default)]
struct FakeHeldProcesses {
    children: HashMap<u32, FakeHeldRecord>,
    observed: HashMap<u32, ProcessStart>,
    markers: Vec<ProcessIdentity>,
    created: usize,
    released: usize,
    aborted: usize,
    reaped: usize,
}

struct FakeHeldRecord {
    identity: ProcessIdentity,
    exit: Option<ExitOutcome>,
}

impl FakeHeldProcessManager {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_stdout(mut self, bytes: impl Into<Vec<u8>>) -> Self {
        self.stdout = bytes.into();
        self
    }

    /// Maximum outstanding holds, independent of the injected admission charge.
    pub fn with_capacity(mut self, capacity: usize) -> Self {
        self.capacity = Some(capacity);
        self
    }

    /// Pause after creating the owned hold, to exercise cancellation of prepare.
    pub fn with_prepare_barrier(mut self, barrier: Arc<tokio::sync::Notify>) -> Self {
        self.prepare_barrier = Some(barrier);
        self
    }

    /// Created, released, aborted, reaped. A synthetic released agent exits at once.
    pub fn counts(&self) -> (usize, usize, usize, usize) {
        let state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        (state.created, state.released, state.aborted, state.reaped)
    }

    pub fn markers(&self) -> Vec<ProcessIdentity> {
        self.state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .markers
            .clone()
    }

    pub fn stdin_bytes(&self) -> Vec<u8> {
        self.stdin.lock().unwrap_or_else(|e| e.into_inner()).clone()
    }

    /// Script disappearance or PID reuse. This does not grant ownership of it.
    pub fn set_observed(&self, pid: u32, start: Option<ProcessStart>) {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        match start {
            Some(start) => {
                state.observed.insert(pid, start);
            }
            None => {
                state.observed.remove(&pid);
            }
        }
    }

    /// End a synthetic held child before release, with no agent marker.
    pub fn exit_held(&self, identity: &ProcessIdentity, exit: ExitOutcome) {
        self.state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .finish(identity, exit, false);
    }
}

impl FakeHeldProcesses {
    fn finish(&mut self, identity: &ProcessIdentity, exit: ExitOutcome, aborted: bool) {
        let Some(record) = self.children.get_mut(&identity.pid) else {
            return;
        };
        if record.identity != *identity || record.exit.is_some() {
            return;
        }
        record.exit = Some(exit);
        self.reaped += 1;
        self.aborted += usize::from(aborted);
        // A later process under the same PID is never ours to remove.
        if self.observed.get(&identity.pid) == Some(&identity.start) {
            self.observed.remove(&identity.pid);
        }
    }
}

struct FakeHeldOwner {
    identity: ProcessIdentity,
    manager: FakeHeldProcessManager,
    _admission: Box<dyn SpawnReservation>,
    stdin: StdioMode,
}

impl Drop for FakeHeldOwner {
    fn drop(&mut self) {
        self.manager
            .state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .finish(
                &self.identity,
                ExitOutcome {
                    code: None,
                    signal: Some(9),
                },
                true,
            );
    }
}

#[async_trait]
impl HeldOwner for FakeHeldOwner {
    fn identity(&self) -> &ProcessIdentity {
        &self.identity
    }

    fn try_exit(&self) -> Option<ExitOutcome> {
        self.manager
            .state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .children
            .get(&self.identity.pid)
            .and_then(|record| record.exit)
    }

    fn release(self: Box<Self>) -> Result<SpawnedChild> {
        {
            let mut state = self.manager.state.lock().unwrap_or_else(|e| e.into_inner());
            if state
                .children
                .get(&self.identity.pid)
                .is_none_or(|record| record.exit.is_some())
                || state.observed.get(&self.identity.pid) != Some(&self.identity.start)
            {
                return Err(crate::Error::other(
                    "synthetic held child is no longer live",
                ));
            }
            state.markers.push(self.identity.clone());
            state.released += 1;
            state.finish(
                &self.identity,
                ExitOutcome {
                    code: Some(0),
                    signal: None,
                },
                false,
            );
        }
        Ok(SpawnedChild {
            pid: self.identity.pid,
            stdout: Some(Box::new(io::Cursor::new(self.manager.stdout.clone()))),
            stderr: Some(Box::new(io::Cursor::new(Vec::<u8>::new()))),
            stdin: match self.stdin {
                StdioMode::Ignore => None,
                StdioMode::Pipe => Some(Box::new(CaptureWriter(Arc::clone(&self.manager.stdin)))),
            },
            exit: ExitSignal::resolved(ExitOutcome {
                code: Some(0),
                signal: None,
            }),
        })
    }

    async fn abort(self: Box<Self>) -> Result<()> {
        // Drop synchronously removes and reaps this purely in-memory child.
        drop(self);
        Ok(())
    }
}

#[async_trait]
impl HeldProcessManager for FakeHeldProcessManager {
    async fn spawn_held(
        &self,
        mut admission: Box<dyn SpawnReservation>,
        request: HeldSpawn<'_>,
    ) -> Result<HeldChild> {
        // Existing admission implementations retain an already granted charge.
        if !admission.try_admit() {
            return Err(crate::Error::other("synthetic launch admission refused"));
        }
        if let HeldEntry::Directory(directory) = request.entry {
            directory.checked_file()?;
        }
        let identity = {
            let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
            let outstanding = state
                .children
                .values()
                .filter(|record| record.exit.is_none())
                .count();
            if self
                .capacity
                .is_some_and(|capacity| outstanding >= capacity)
            {
                return Err(crate::Error::other("synthetic launch capacity exhausted"));
            }
            let sequence = u32::try_from(state.created)
                .ok()
                .and_then(|n| FAKE_PID.checked_add(n))
                .ok_or_else(|| crate::Error::other("synthetic process identities exhausted"))?;
            let identity = ProcessIdentity {
                pid: sequence,
                start: ProcessStart::from_recorded(&format!("synthetic:{sequence}"))?,
            };
            // Scripted foreign identities are never adopted or replaced.
            if state.observed.contains_key(&identity.pid) {
                return Err(crate::Error::other("synthetic PID already observed"));
            }
            state.created += 1;
            state.observed.insert(identity.pid, identity.start.clone());
            state.children.insert(
                identity.pid,
                FakeHeldRecord {
                    identity: identity.clone(),
                    exit: None,
                },
            );
            identity
        };
        let child = HeldChild::new(Box::new(FakeHeldOwner {
            identity,
            manager: self.clone(),
            _admission: admission,
            stdin: request.stdin,
        }));
        if let Some(barrier) = &self.prepare_barrier {
            barrier.notified().await;
        }
        Ok(child)
    }

    fn observe(&self, pid: u32) -> Result<Option<ProcessStart>> {
        Ok(self
            .state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .observed
            .get(&pid)
            .cloned())
    }

    async fn stop_identified(
        &self,
        identity: &ProcessIdentity,
        _grace: Duration,
    ) -> Result<IdentifiedStop> {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        match state.observed.get(&identity.pid) {
            None => Ok(IdentifiedStop::NotRunning),
            Some(start) if start != &identity.start => Ok(IdentifiedStop::Replaced),
            Some(_) => {
                if !state
                    .children
                    .get(&identity.pid)
                    .is_some_and(|record| record.identity == *identity && record.exit.is_none())
                {
                    return Err(crate::Error::other("synthetic process is not owned"));
                }
                state.finish(
                    identity,
                    ExitOutcome {
                        code: None,
                        signal: Some(9),
                    },
                    true,
                );
                Ok(IdentifiedStop::Stopped)
            }
        }
    }
}

/// Stands in for a child's stdin by appending to a shared buffer.
#[derive(Debug)]
struct CaptureWriter(Arc<Mutex<Vec<u8>>>);

impl AsyncWrite for CaptureWriter {
    fn poll_write(
        self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        self.0
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .extend_from_slice(buf);
        Poll::Ready(Ok(buf.len()))
    }

    fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }

    fn poll_shutdown(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::PathBuf;

    fn opts() -> SpawnOptions {
        SpawnOptions {
            cwd: PathBuf::from("/tmp/ws"),
            ..Default::default()
        }
    }

    #[test]
    fn spawn_reports_the_fixed_pid_and_records_the_argv() {
        let pm = FakeProcessManager::new();
        let child = pm.spawn("git", &["status".to_owned()], opts()).unwrap();
        assert_eq!(child.pid, 12345);
        assert_eq!(
            pm.spawned(),
            vec![("git".to_owned(), vec!["status".to_owned()])]
        );
    }

    #[tokio::test]
    async fn a_scripted_child_streams_stdout_and_stderr_then_ends() {
        use tokio::io::AsyncReadExt;

        let pm = FakeProcessManager::new()
            .with_stdout_lines(["{\"type\":\"a\"}", "{\"type\":\"b\"}"])
            .with_stderr("boom\n");
        let mut child = pm.spawn("agent", &[], opts()).unwrap();

        let mut out = String::new();
        child
            .stdout
            .take()
            .expect("scripted stdout")
            .read_to_string(&mut out)
            .await
            .unwrap();
        assert_eq!(out, "{\"type\":\"a\"}\n{\"type\":\"b\"}\n");

        let mut err = String::new();
        child
            .stderr
            .take()
            .expect("scripted stderr")
            .read_to_string(&mut err)
            .await
            .unwrap();
        assert_eq!(err, "boom\n");
    }

    #[tokio::test]
    async fn stdin_is_only_piped_on_request_and_is_captured() {
        use tokio::io::AsyncWriteExt;

        let pm = FakeProcessManager::new();
        assert!(
            pm.spawn("agent", &[], opts()).unwrap().stdin.is_none(),
            "Ignore is /dev/null, so there is nothing to write to"
        );

        let mut child = pm
            .spawn(
                "codex",
                &[],
                SpawnOptions {
                    stdin: StdioMode::Pipe,
                    ..opts()
                },
            )
            .unwrap();
        let mut stdin = child.stdin.take().expect("piped stdin");
        stdin.write_all(b"the prompt").await.unwrap();
        stdin.shutdown().await.unwrap();

        assert_eq!(pm.stdin_text(), "the prompt");
        assert_eq!(pm.stdin_bytes(), b"the prompt");
    }

    #[tokio::test]
    async fn a_silent_child_yields_an_immediately_empty_stdout() {
        use tokio::io::AsyncReadExt;

        let pm = FakeProcessManager::new();
        let mut child = pm.spawn("agent", &[], opts()).unwrap();
        let mut out = String::new();
        child
            .stdout
            .take()
            .expect("stdout")
            .read_to_string(&mut out)
            .await
            .unwrap();
        assert!(out.is_empty());
    }

    #[tokio::test]
    async fn a_spawned_child_exits_successfully_by_default() {
        let pm = FakeProcessManager::new();
        let child = pm.spawn("true", &[], opts()).unwrap();
        assert!(child.exit.wait().await.success());

        let pm = FakeProcessManager::new().with_exit(ExitOutcome {
            code: Some(1),
            signal: None,
        });
        let child = pm.spawn("false", &[], opts()).unwrap();
        assert_eq!(child.exit.wait().await.code, Some(1));
    }

    #[test]
    fn is_alive_is_true_by_default() {
        let pm = FakeProcessManager::new();
        assert!(pm.is_alive(1));
        assert!(pm.is_alive(99999));
    }

    #[test]
    fn specific_pids_can_be_marked_dead() {
        let pm = FakeProcessManager::new();
        pm.set_dead(4242);
        assert!(!pm.is_alive(4242));
        assert!(pm.is_alive(1));
        pm.set_alive(4242);
        assert!(pm.is_alive(4242));
    }

    #[test]
    fn the_default_can_be_flipped_to_dead() {
        let pm = FakeProcessManager::new();
        pm.set_all_dead(true);
        assert!(!pm.is_alive(1));
        pm.set_all_dead(false);
        assert!(pm.is_alive(1));
    }

    #[tokio::test]
    async fn killing_records_the_signal_and_makes_the_pid_look_dead() {
        let pm = FakeProcessManager::new();
        pm.kill(12345, Signal::Term);
        assert_eq!(pm.killed(), vec![(12345, Signal::Term)]);
        assert!(!pm.is_alive(12345));

        pm.kill_with_grace(777, Duration::from_secs(3)).await;
        assert_eq!(pm.killed_with_grace(), vec![(777, Duration::from_secs(3))]);
        assert!(!pm.is_alive(777));
    }

    #[test]
    fn the_pid_is_overridable() {
        let pm = FakeProcessManager::new().with_pid(7);
        assert_eq!(pm.pid(), 7);
        assert_eq!(pm.spawn("x", &[], opts()).unwrap().pid, 7);
    }

    #[tokio::test]
    async fn works_as_a_trait_object() {
        let pm: Arc<dyn ProcessManager> = Arc::new(FakeProcessManager::new());
        assert!(pm.is_alive(1));
        pm.kill_with_grace(1, Duration::from_secs(1)).await;
        assert!(!pm.is_alive(1));
    }
}

#[cfg(test)]
mod held_tests {
    use super::*;
    use crate::process::{
        HeldEntry, HeldProcessManager, HeldSpawn, NoopSpawnAdmission, SpawnAdmission,
    };
    use std::path::Path;

    fn request() -> HeldSpawn<'static> {
        HeldSpawn {
            command: "synthetic-agent",
            args: &[],
            entry: HeldEntry::SharedRoot(Path::new(".")),
            env: Default::default(),
            stdin: StdioMode::Pipe,
            inherit_env: Default::default(),
        }
    }

    #[tokio::test]
    async fn held_release_is_the_only_agent_marker_and_preserves_identity_and_pipes() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let pm = FakeHeldProcessManager::new().with_stdout("output");
        let held = pm
            .spawn_held(NoopSpawnAdmission.reserve().await, request())
            .await
            .unwrap();
        let identity = held.identity().clone();
        assert_eq!(
            pm.observe(identity.pid).unwrap(),
            Some(identity.start.clone())
        );
        assert_eq!(held.try_exit(), None);
        assert!(pm.markers().is_empty());
        assert_eq!(pm.counts(), (1, 0, 0, 0));
        let mut child = held.release().unwrap();
        assert_eq!(child.pid, identity.pid);
        assert_eq!(pm.markers(), vec![identity]);
        let mut out = String::new();
        child
            .stdout
            .as_mut()
            .unwrap()
            .read_to_string(&mut out)
            .await
            .unwrap();
        assert_eq!(out, "output");
        child
            .stdin
            .as_mut()
            .unwrap()
            .write_all(b"prompt")
            .await
            .unwrap();
        assert_eq!(pm.stdin_bytes(), b"prompt");
        assert!(child.exit.wait().await.success());
        assert_eq!(pm.counts(), (1, 1, 0, 1));
    }

    #[tokio::test]
    async fn held_abort_and_drop_reap_without_agent_execution() {
        let pm = FakeHeldProcessManager::new();
        let held = pm
            .spawn_held(NoopSpawnAdmission.reserve().await, request())
            .await
            .unwrap();
        held.abort().await.unwrap();
        let held = pm
            .spawn_held(NoopSpawnAdmission.reserve().await, request())
            .await
            .unwrap();
        drop(held);
        assert!(pm.markers().is_empty());
        assert_eq!(pm.counts(), (2, 0, 2, 2));
    }
    struct Admission {
        allowed: bool,
        drops: Arc<std::sync::atomic::AtomicUsize>,
    }
    impl Drop for Admission {
        fn drop(&mut self) {
            self.drops.fetch_add(1, Ordering::SeqCst);
        }
    }
    impl SpawnReservation for Admission {
        fn try_admit(&mut self) -> bool {
            self.allowed
        }
        fn enter(self: Box<Self>) -> Box<dyn crate::process::SpawnScope> {
            panic!(
                "held preparation must retain the reservation, not enter the immediate spawn scope"
            )
        }
    }
    fn admission(
        allowed: bool,
        drops: &Arc<std::sync::atomic::AtomicUsize>,
    ) -> Box<dyn SpawnReservation> {
        Box::new(Admission {
            allowed,
            drops: Arc::clone(drops),
        })
    }

    #[tokio::test]
    async fn held_refuses_admission_directory_and_capacity_before_creating_a_child() {
        let drops = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let pm = FakeHeldProcessManager::new().with_capacity(1);
        assert!(
            pm.spawn_held(admission(false, &drops), request())
                .await
                .is_err()
        );
        assert_eq!(pm.counts(), (0, 0, 0, 0));
        let temp = tempfile::tempdir().unwrap();
        let directory = crate::workspace::WorkspaceDirectory::new(
            std::fs::File::open(temp.path()).unwrap(),
            |_| {
                Err(orch_domain::DomainError::Workspace {
                    message: "directory replaced".into(),
                    hint: None,
                }
                .into())
            },
        );
        let mut refused = request();
        refused.entry = HeldEntry::Directory(&directory);
        assert!(
            pm.spawn_held(admission(true, &drops), refused)
                .await
                .is_err()
        );
        assert_eq!(pm.counts(), (0, 0, 0, 0));
        let held = pm
            .spawn_held(admission(true, &drops), request())
            .await
            .unwrap();
        assert_eq!(drops.load(Ordering::SeqCst), 2);
        assert!(
            pm.spawn_held(admission(true, &drops), request())
                .await
                .is_err()
        );
        assert_eq!(pm.counts(), (1, 0, 0, 0));
        assert_eq!(drops.load(Ordering::SeqCst), 3);
        held.abort().await.unwrap();
        assert_eq!(drops.load(Ordering::SeqCst), 4);
        let held = pm
            .spawn_held(admission(true, &drops), request())
            .await
            .unwrap();
        held.release().unwrap();
        assert_eq!(drops.load(Ordering::SeqCst), 5);
    }

    #[tokio::test]
    async fn held_directory_is_rechecked_at_handoff_and_not_retained() {
        let temp = tempfile::tempdir().unwrap();
        let checks = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let captured = Arc::clone(&checks);
        let directory = crate::workspace::WorkspaceDirectory::new(
            std::fs::File::open(temp.path()).unwrap(),
            move |_| {
                captured.fetch_add(1, Ordering::SeqCst);
                Ok(())
            },
        );
        let pm = FakeHeldProcessManager::new();
        let mut input = request();
        input.entry = HeldEntry::Directory(&directory);
        let held = pm
            .spawn_held(NoopSpawnAdmission.reserve().await, input)
            .await
            .unwrap();
        assert_eq!(checks.load(Ordering::SeqCst), 1);
        drop(directory);
        assert_eq!(Arc::strong_count(&checks), 1);
        held.abort().await.unwrap();
    }

    #[tokio::test]
    async fn held_prepare_cancellation_reaps_and_retains_admission_until_cleanup() {
        let drops = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let pm = FakeHeldProcessManager::new()
            .with_prepare_barrier(Arc::new(tokio::sync::Notify::new()));
        let worker = pm.clone();
        let permit = admission(true, &drops);
        let task = tokio::spawn(async move { worker.spawn_held(permit, request()).await });
        tokio::time::timeout(Duration::from_secs(2), async {
            while pm.counts().0 == 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert_eq!(drops.load(Ordering::SeqCst), 0);
        assert!(pm.markers().is_empty());
        task.abort();
        assert!(task.await.is_err());
        assert_eq!(drops.load(Ordering::SeqCst), 1);
        assert_eq!(pm.counts(), (1, 0, 1, 1));
        assert!(pm.markers().is_empty());
    }

    #[tokio::test]
    async fn held_identity_stop_refuses_reused_and_foreign_pids() {
        let pm = FakeHeldProcessManager::new();
        let held = pm
            .spawn_held(NoopSpawnAdmission.reserve().await, request())
            .await
            .unwrap();
        let original = held.identity().clone();
        let replacement = ProcessStart::from_recorded("another-boot:1").unwrap();
        pm.set_observed(original.pid, Some(replacement.clone()));
        assert_eq!(
            pm.stop_identified(&original, Duration::ZERO).await.unwrap(),
            IdentifiedStop::Replaced
        );
        assert!(held.release().is_err());
        assert_eq!(pm.observe(original.pid).unwrap(), Some(replacement.clone()));
        assert_eq!(pm.counts(), (1, 0, 1, 1));
        let foreign = ProcessIdentity {
            pid: original.pid,
            start: replacement,
        };
        assert!(pm.stop_identified(&foreign, Duration::ZERO).await.is_err());
        assert!(pm.observe(foreign.pid).unwrap().is_some());
        assert!(pm.markers().is_empty());
    }

    #[tokio::test]
    async fn held_exit_and_identified_stop_prevent_release_without_double_reap() {
        let pm: Arc<dyn HeldProcessManager> = Arc::new(FakeHeldProcessManager::new());
        let held = pm
            .spawn_held(NoopSpawnAdmission.reserve().await, request())
            .await
            .unwrap();
        let identity = held.identity().clone();
        assert_eq!(
            pm.stop_identified(&identity, Duration::ZERO).await.unwrap(),
            IdentifiedStop::Stopped
        );
        assert!(held.try_exit().is_some());
        assert!(held.release().is_err());
        assert_eq!(
            pm.stop_identified(&identity, Duration::ZERO).await.unwrap(),
            IdentifiedStop::NotRunning
        );
        let pm = FakeHeldProcessManager::new();
        let held = pm
            .spawn_held(NoopSpawnAdmission.reserve().await, request())
            .await
            .unwrap();
        let exit = ExitOutcome {
            code: Some(7),
            signal: None,
        };
        pm.exit_held(held.identity(), exit);
        assert_eq!(held.try_exit(), Some(exit));
        assert!(held.release().is_err());
        assert_eq!(pm.counts(), (1, 0, 0, 1));
        assert!(pm.markers().is_empty());
    }

    #[test]
    fn held_start_tokens_are_bounded_opaque_equality_values() {
        let token = ProcessStart::from_recorded("boot:123").unwrap();
        assert_eq!(token.as_str(), "boot:123");
        assert_eq!(token, token.clone());
        assert_ne!(
            token,
            ProcessStart::from_recorded("other-boot:123").unwrap()
        );
        for bad in ["", "\0", "boot\n123", &"x".repeat(257)] {
            assert!(ProcessStart::from_recorded(bad).is_err());
        }
    }
    struct PendingAbortOwner {
        identity: ProcessIdentity,
        drops: Arc<std::sync::atomic::AtomicUsize>,
    }
    impl Drop for PendingAbortOwner {
        fn drop(&mut self) {
            self.drops.fetch_add(1, Ordering::SeqCst);
        }
    }
    #[async_trait]
    impl HeldOwner for PendingAbortOwner {
        fn identity(&self) -> &ProcessIdentity {
            &self.identity
        }
        fn try_exit(&self) -> Option<ExitOutcome> {
            None
        }
        fn release(self: Box<Self>) -> Result<SpawnedChild> {
            Err(crate::Error::other("injected handoff failure"))
        }
        async fn abort(self: Box<Self>) -> Result<()> {
            std::future::pending::<()>().await;
            drop(self);
            Ok(())
        }
    }

    #[tokio::test]
    async fn held_owner_drop_survives_cancelled_abort_and_failed_release() {
        let drops = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let owner = || {
            HeldChild::new(Box::new(PendingAbortOwner {
                identity: ProcessIdentity {
                    pid: 1,
                    start: ProcessStart::from_recorded("synthetic:1").unwrap(),
                },
                drops: Arc::clone(&drops),
            }))
        };
        let mut abort = Box::pin(owner().abort());
        assert!(futures::poll!(abort.as_mut()).is_pending());
        assert_eq!(drops.load(Ordering::SeqCst), 0);
        drop(abort);
        assert_eq!(drops.load(Ordering::SeqCst), 1);
        assert!(owner().release().is_err());
        assert_eq!(drops.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn held_contention_keeps_only_one_charge_and_creates_only_one_child() {
        let pm = FakeHeldProcessManager::new().with_capacity(1);
        let drops = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let mut attempts = tokio::task::JoinSet::new();
        for _ in 0..8 {
            let worker = pm.clone();
            let permit = admission(true, &drops);
            attempts.spawn(async move { worker.spawn_held(permit, request()).await });
        }
        let mut held = Vec::new();
        let mut refused = 0;
        while let Some(attempt) = attempts.join_next().await {
            match attempt.unwrap() {
                Ok(child) => held.push(child),
                Err(_) => refused += 1,
            }
        }
        assert_eq!(held.len(), 1);
        assert_eq!(refused, 7);
        assert_eq!(drops.load(Ordering::SeqCst), 7);
        assert_eq!(pm.counts(), (1, 0, 0, 0));
        drop(held);
        assert_eq!(drops.load(Ordering::SeqCst), 8);
        assert_eq!(pm.counts(), (1, 0, 1, 1));
    }
}

// The legacy double deliberately grants no continuing custody or closure.
#[async_trait]
impl crate::process::RecoverableProcessManager for FakeHeldProcessManager {
    type Owner = ();
}

#[cfg(test)]
mod custody_tests {
    use super::*;
    use crate::process::{
        CustodyBinding, CustodyRefusal, RecoverableProcessManager, Recovery, RecoveryReference,
    };
    #[tokio::test]
    async fn custody_defaults_refuse_legacy_without_spawning_or_signalling() {
        let manager = FakeHeldProcessManager::new();
        let binding = CustodyBinding {
            project: "project_test".into(),
            run: "run_test".into(),
            nonce: "a".repeat(64),
        };
        let identity = ProcessIdentity {
            pid: FAKE_PID,
            start: ProcessStart::from_recorded("synthetic:1").unwrap(),
        };
        let reference =
            RecoveryReference::from_recorded(&format!("{}.json", binding.nonce)).unwrap();
        assert!(matches!(
            manager
                .recover(&(), &binding, &identity, &reference)
                .await
                .unwrap(),
            Recovery::Unavailable(CustodyRefusal::Legacy)
        ));
        assert_eq!(manager.counts(), (0, 0, 0, 0));
        for bad in [
            "../record.json".to_owned(),
            format!("{}.json", "é".repeat(32)),
            format!("{}.json", "g".repeat(64)),
        ] {
            assert!(RecoveryReference::from_recorded(&bad).is_err());
        }
    }
}
