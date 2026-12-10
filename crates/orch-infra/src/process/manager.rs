//! [`SystemProcessManager`].
//!
//! **Why this is hand-rolled rather than built on `process-wrap`**
//! (ARCHITECTURE §4.8 exemption (b)): the contract needs a *pid-keyed*
//! API — "there is no registry of spawned processes, the PID in
//! `state.running` is the only handle" — so `kill`,
//! `is_alive` and `kill_with_grace` cannot go through a child handle at all,
//! and must keep the group-first/fallback/swallow-errors shape.
//! `process-wrap` only covers the remaining piece, the process group, and its
//! `ProcessGroupChild::wait()` additionally waits for the *whole group* to be
//! reaped, which would delay our `ExitSignal` past node's `close` event
//! whenever an agent CLI leaves a background child alive. The group itself
//! comes from `Command::process_group(0)`, which is a safe std API, so
//! nothing here needs `unsafe` (the crate forbids it).

use std::ffi::OsString;
use std::os::unix::process::ExitStatusExt;
use std::path::PathBuf;
use std::process::Stdio;
use std::sync::Arc;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use nix::errno::Errno;
use nix::unistd::Pid;
use orch_core::error::{Error, Result};
use orch_core::process::{
    EnvInheritance, ExitOutcome, ExitSignal, KILL_POLL_INTERVAL, ProcessManager,
    REMOTE_ENV_PASSTHROUGH, Signal, SpawnOptions, SpawnedChild, StdioMode, secret_env_names,
};

#[cfg(target_os = "linux")]
use orch_core::process::WorkspaceTool;

/// The real process manager. Stateless and cheap to clone.
#[derive(Debug, Clone, Copy, Default)]
pub struct SystemProcessManager;

impl SystemProcessManager {
    pub fn new() -> Self {
        SystemProcessManager
    }
}

/// The pid as something safe to hand to `kill(2)`, or `None` if it is not a
/// single real process.
///
/// Two values must never reach `kill`, and `state.running` is populated from
/// JSON on disk, so both are reachable from a stale or hand-edited file:
///
/// - **0** means "every process in the caller's own group" — the orchestrator
///   would SIGTERM itself and every agent it started;
/// - anything above [`i32::MAX`] wraps to a negative `i32`, and a negative
///   target is a *process group*; `u32::MAX` in particular wraps to `-1`,
///   which signals **every process the user can signal**.
///
/// `kill` negates this value itself to signal the group first, so the result
/// is always strictly positive.
pub(crate) fn signal_target(pid: u32) -> Option<i32> {
    match i32::try_from(pid) {
        Ok(pid) if pid > 0 => Some(pid),
        _ => {
            tracing::warn!(pid, "refusing to signal: not a single process id");
            None
        }
    }
}

fn to_nix(signal: Signal) -> nix::sys::signal::Signal {
    use nix::sys::signal::Signal as S;
    match signal {
        Signal::Term => S::SIGTERM,
        Signal::Kill => S::SIGKILL,
        Signal::Int => S::SIGINT,
        Signal::Hup => S::SIGHUP,
    }
}

#[async_trait]
impl ProcessManager for SystemProcessManager {
    /// `kill(pid, 0)` succeeds, **or** fails with `EPERM` — the process exists
    /// but we may not signal it.
    fn is_alive(&self, pid: u32) -> bool {
        let Some(pid) = signal_target(pid) else {
            // Not a process, so not alive. Reporting `true` here — which
            // `kill(0, 0)` does, because the caller's own group exists — would
            // have reconcile keep waiting on a running entry forever.
            return false;
        };
        match nix::sys::signal::kill(Pid::from_raw(pid), None) {
            Ok(()) => true,
            Err(Errno::EPERM) => true,
            Err(_) => false,
        }
    }

    /// Signals the whole process **group** first, so a child's own children
    /// (vitest, playwright, …) are reaped too, and falls back to the bare pid.
    /// Errors are swallowed either way: the process is simply already gone.
    fn kill(&self, pid: u32, signal: Signal) {
        let signal = to_nix(signal);
        let Some(pid) = signal_target(pid) else {
            return;
        };
        if nix::sys::signal::kill(Pid::from_raw(-pid), signal).is_ok() {
            return;
        }
        if let Err(errno) = nix::sys::signal::kill(Pid::from_raw(pid), signal) {
            tracing::debug!(pid, %signal, %errno, "kill failed; process already gone");
        }
    }

    async fn kill_with_grace(&self, pid: u32, grace: Duration) {
        if !self.is_alive(pid) {
            return;
        }

        self.kill(pid, Signal::Term);

        let deadline = Instant::now() + grace;
        while Instant::now() < deadline {
            if !self.is_alive(pid) {
                return;
            }
            tokio::time::sleep(KILL_POLL_INTERVAL).await;
        }

        // Force kill if still alive. Death is not confirmed
        // afterwards.
        tracing::debug!(pid, "grace period expired; sending SIGKILL");
        self.kill(pid, Signal::Kill);
    }

    fn spawn(&self, command: &str, args: &[String], opts: SpawnOptions) -> Result<SpawnedChild> {
        spawn_with(command, args, opts, None, None, false)
    }

    #[cfg(target_os = "linux")]
    fn spawn_workspace_tool(
        &self,
        tool: WorkspaceTool,
        args: &[String],
        opts: SpawnOptions,
    ) -> Result<SpawnedChild> {
        spawn_with(workspace_tool_path(tool), args, opts, None, None, true)
    }
}

/// A [`SystemProcessManager`] whose children never see this process's live
/// environment: every spawn starts from `env_clear()`, then the immutable
/// snapshot taken at daemon start, then the per-spawn overlay
/// ([`SpawnOptions::env`]), then `forced` (the daemon's own routing keys,
/// which an inherited shell variable must not redirect). Signals and
/// liveness are exactly [`SystemProcessManager`]'s. Workspace tools then apply
/// their closed environment projection.
///
/// The daemon uses this so that what an agent's child inherits is decided
/// once, at the owner's explicit start, and never by a later `set_var` or by
/// variables that only configured the daemon's own listener.
#[derive(Debug, Clone)]
pub struct SnapshotEnvProcessManager {
    snapshot: Arc<EnvSnapshot>,
    work: Option<Arc<super::gate::SpawnWork>>,
}

/// The environment a [`SnapshotEnvProcessManager`] spawns with.
#[derive(Debug, Clone, Default)]
pub struct EnvSnapshot {
    /// Inherited variables, already filtered by the daemon's denylist.
    pub base: Vec<(OsString, OsString)>,
    /// Applied over the per-spawn overlay, before workspace-tool projection.
    pub forced: Vec<(String, String)>,
}

#[cfg(test)]
mod sealed_launch_tests {
    use super::*;
    use crate::process::gate::{SpawnObservation, SpawnObserver, SpawnSite, SpawnStage};
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[derive(Default)]
    struct Entered(AtomicUsize);
    impl SpawnObserver for Entered {
        fn observe(&self, event: SpawnObservation) {
            if event.stage == SpawnStage::Entered {
                self.0.fetch_add(1, Ordering::SeqCst);
            }
        }
    }

    #[tokio::test]
    async fn guard_sealed_launch_never_enters_the_spawn_observer() {
        let work = Arc::new(super::super::gate::SpawnWork::default());
        let manager =
            SnapshotEnvProcessManager::new(EnvSnapshot::default()).with_spawn_work(work.clone());
        let observer = Arc::new(Entered::default());
        let reservation =
            crate::process::gate::reserve_observed(SpawnSite::Launch, Some(observer.clone())).await;
        work.seal();
        let result = reservation.run(|| manager.spawn("/bin/true", &[], SpawnOptions::default()));
        assert!(result.is_err());
        assert_eq!(observer.0.load(Ordering::SeqCst), 0);
        assert!(work.is_idle());
    }
}

impl SnapshotEnvProcessManager {
    pub fn new(snapshot: EnvSnapshot) -> Self {
        SnapshotEnvProcessManager {
            snapshot: Arc::new(snapshot),
            work: None,
        }
    }
    pub fn with_spawn_work(mut self, work: Arc<super::gate::SpawnWork>) -> Self {
        self.work = Some(work);
        self
    }
}

#[async_trait]
impl ProcessManager for SnapshotEnvProcessManager {
    fn is_alive(&self, pid: u32) -> bool {
        SystemProcessManager.is_alive(pid)
    }

    fn kill(&self, pid: u32, signal: Signal) {
        SystemProcessManager.kill(pid, signal);
    }

    async fn kill_with_grace(&self, pid: u32, grace: Duration) {
        SystemProcessManager.kill_with_grace(pid, grace).await;
    }

    fn spawn(&self, command: &str, args: &[String], opts: SpawnOptions) -> Result<SpawnedChild> {
        spawn_with(
            command,
            args,
            opts,
            Some(&self.snapshot),
            self.work.as_ref(),
            false,
        )
    }

    #[cfg(target_os = "linux")]
    fn spawn_workspace_tool(
        &self,
        tool: WorkspaceTool,
        args: &[String],
        opts: SpawnOptions,
    ) -> Result<SpawnedChild> {
        spawn_with(
            workspace_tool_path(tool),
            args,
            opts,
            Some(&self.snapshot),
            self.work.as_ref(),
            true,
        )
    }
}

// Other hosts retain the trait's fail-closed default until their tools are signed.
#[cfg(target_os = "linux")]
fn workspace_tool_path(tool: WorkspaceTool) -> &'static str {
    match tool {
        WorkspaceTool::Git => "/usr/bin/git",
        WorkspaceTool::Rsync => "/usr/bin/rsync",
    }
}

// Construction and use share the existing gate. Production immediately spawns;
// tests inspect inert commands without executing any image.
fn with_spawn_command<T>(
    command: &str,
    args: &[String],
    opts: &SpawnOptions,
    snapshot: Option<&EnvSnapshot>,
    workspace_tool: bool,
    use_command: impl FnOnce(tokio::process::Command) -> T,
) -> T {
    super::gate::with_spawn_gate(|| {
        let mut cmd = tokio::process::Command::new(command);
        cmd.args(args)
            .stdin(match opts.stdin {
                StdioMode::Ignore => Stdio::null(),
                StdioMode::Pipe => Stdio::piped(),
            })
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());

        if !opts.cwd.as_os_str().is_empty() {
            cmd.current_dir(&opts.cwd);
        }
        match snapshot {
            None => {
                if opts.inherit_env == EnvInheritance::WithoutSecrets {
                    let passthrough = std::env::var_os(REMOTE_ENV_PASSTHROUGH);
                    for name in secret_env_names(std::env::vars_os(), passthrough.as_deref()) {
                        cmd.env_remove(name);
                    }
                }
            }
            Some(snapshot) => {
                cmd.env_clear();
                let removed = if opts.inherit_env == EnvInheritance::WithoutSecrets {
                    let passthrough = snapshot
                        .base
                        .iter()
                        .find(|(name, _)| name == REMOTE_ENV_PASSTHROUGH)
                        .map(|(_, value)| value.as_os_str());
                    secret_env_names(snapshot.base.iter().cloned(), passthrough)
                } else {
                    Vec::new()
                };
                for (name, value) in &snapshot.base {
                    if !removed.contains(name) {
                        cmd.env(name, value);
                    }
                }
            }
        }
        for (key, value) in &opts.env {
            cmd.env(key, value);
        }
        if let Some(snapshot) = snapshot {
            for (key, value) in &snapshot.forced {
                cmd.env(key, value);
            }
        }

        // WT3: this is deliberately after every composition layer, including future
        // forced names. No input supplies a retained value before the first image.
        if workspace_tool {
            cmd.env_clear().envs([
                ("PATH", "/usr/bin:/bin"),
                ("LANG", "C"),
                ("LC_ALL", "C"),
                ("GIT_CONFIG_NOSYSTEM", "1"),
                ("GIT_CONFIG_SYSTEM", "/dev/null"),
                ("GIT_CONFIG_GLOBAL", "/dev/null"),
            ]);
        }

        // node's `detached: true`: a new process group whose pgid is the
        // child's pid, which is what makes `kill(-pid)` reach the whole tree.
        cmd.process_group(0);

        use_command(cmd)
    })
}

/// Ordinary spawns with `snapshot: None` inherit this process's environment.
/// Workspace tools close both environment paths after composition.
fn spawn_with(
    command: &str,
    args: &[String],
    opts: SpawnOptions,
    snapshot: Option<&EnvSnapshot>,
    work: Option<&Arc<super::gate::SpawnWork>>,
    workspace_tool: bool,
) -> Result<SpawnedChild> {
    let lease = work
        .map(|work| {
            super::gate::take_admitted_work(work)
                .or_else(|| work.track())
                .ok_or_else(|| Error::other("spawn admission closed"))
        })
        .transpose()?;
    let mut child =
        with_spawn_command(command, args, &opts, snapshot, workspace_tool, |mut cmd| {
            cmd.spawn()
        })
        .map_err(|source| spawn_error(command, source))?;
    // A child with no pid is reported as `Failed to spawn process: <command>`;
    // here that case is the `Err` above, and
    // a successfully spawned child always has one until it is reaped.
    let pid = child
        .id()
        .ok_or_else(|| Error::other(format!("Failed to spawn process: {command}")))?;

    let stdout = child.stdout.take();
    let stderr = child.stderr.take();
    let stdin = child.stdin.take();

    // Reap in the background. This is both the `ExitSignal` source and
    // what keeps `is_alive` honest: an unreaped child stays a zombie and
    // `kill(pid, 0)` would keep answering "alive". No `kill_on_drop`, so
    // the child outlives us exactly as node's `proc.unref()` allows.
    let (notifier, exit) = ExitSignal::channel();
    tokio::spawn(async move {
        let _lease = lease;
        let outcome = match child.wait().await {
            Ok(status) => ExitOutcome {
                code: status.code(),
                signal: status.signal(),
            },
            Err(err) => {
                tracing::warn!(pid, error = %err, "failed to reap child");
                ExitOutcome {
                    code: None,
                    signal: None,
                }
            }
        };
        notifier.notify(outcome);
    });

    Ok(SpawnedChild::from_tokio(pid, stdout, stderr, stdin, exit))
}

/// SIGKILLs a probe child's whole process group when dropped before
/// [`GroupKillGuard::disarm`]. A diagnostic whose caller gave up (deadline,
/// cancelled request, closed session) drops its future; without this the
/// child, and anything it forked, would outlive the request that asked for
/// it. The kill goes through `manager`, so a fake manager never sees a real
/// signal for its fake pids.
pub struct GroupKillGuard<'a> {
    manager: &'a dyn ProcessManager,
    pid: Option<u32>,
}

impl<'a> GroupKillGuard<'a> {
    /// Arm for `pid`, which must lead its own process group.
    pub fn new(manager: &'a dyn ProcessManager, pid: u32) -> Self {
        Self {
            manager,
            pid: Some(pid),
        }
    }

    /// The child has been waited for: nothing is left to kill.
    pub fn disarm(&mut self) {
        self.pid = None;
    }
}

impl Drop for GroupKillGuard<'_> {
    fn drop(&mut self) {
        if let Some(pid) = self.pid {
            self.manager.kill(pid, Signal::Kill);
        }
    }
}

fn spawn_error(command: &str, source: std::io::Error) -> Error {
    // `Display` is exactly the user-facing message; the io error stays in the source
    // chain for `ORCHESTRY_DEBUG`.
    tracing::warn!(command, error = %source, "spawn failed");
    Error::Io {
        context: format!("Failed to spawn process: {command}"),
        path: Some(PathBuf::from(command)),
        source,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use orch_core::process::DEFAULT_KILL_GRACE;
    use orch_core::test_support::{describe, wait_for_no_live_members};
    use std::collections::BTreeMap;
    use std::path::Path;
    use tokio::io::AsyncReadExt;

    fn spawn_options_in(cwd: impl AsRef<Path>) -> SpawnOptions {
        SpawnOptions {
            cwd: cwd.as_ref().to_path_buf(),
            ..Default::default()
        }
    }

    fn args(parts: &[&str]) -> Vec<String> {
        parts.iter().map(|part| (*part).to_owned()).collect()
    }

    fn sh(script: &str) -> Vec<String> {
        args(&["-c", script])
    }

    /// Reaping is asynchronous, and these tests run alongside a dozen other
    /// test binaries, so the bound is generous: it returns the moment the
    /// condition holds, and a short one would only buy a flake.
    async fn wait_until_dead(pm: &SystemProcessManager, pid: u32) -> bool {
        for _ in 0..1_000 {
            if !pm.is_alive(pid) {
                return true;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        false
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn workspace_tools_launch_directly_on_both_managers() {
        use orch_core::process::WorkspaceTool;
        let snapshot = SnapshotEnvProcessManager::new(EnvSnapshot::default());
        for manager in [&SystemProcessManager as &dyn ProcessManager, &snapshot] {
            for (tool, prefix) in [
                (WorkspaceTool::Git, "git version "),
                (WorkspaceTool::Rsync, "rsync "),
            ] {
                let mut child = manager
                    .spawn_workspace_tool(tool, &args(&["--version"]), SpawnOptions::default())
                    .expect("supported tool");
                let mut output = String::new();
                child
                    .stdout
                    .take()
                    .unwrap()
                    .read_to_string(&mut output)
                    .await
                    .unwrap();
                assert!(output.starts_with(prefix), "{output}");
                assert!(child.exit.wait().await.success());
            }
        }
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn workspace_tool_commands_project_all_layers_before_any_image() {
        use std::os::unix::ffi::OsStringExt;
        // These entries are inert: inspect Command without executing any image.
        let names = [
            "PATH",
            "LANG",
            "LC_ALL",
            "HOME",
            "XDG_CONFIG_HOME",
            "ORCH_SOCKET",
            "ORCH_FUTURE_FORCED",
            "HF_TOKEN",
            "LD_PRELOAD",
            "LD_LIBRARY_PATH",
            "LD_AUDIT",
            "BASH_ENV",
            "ENV",
            "SHELLOPTS",
            "GIT_CONFIG_COUNT",
            "GIT_CONFIG_KEY_0",
            "GIT_CONFIG_VALUE_0",
            "GIT_CONFIG_PARAMETERS",
            "GIT_CONFIG_NOSYSTEM",
            "GIT_CONFIG_SYSTEM",
            "GIT_CONFIG_GLOBAL",
            "GIT_EXEC_PATH",
            "GIT_TEMPLATE_DIR",
            "GIT_SSH",
            "GIT_SSH_COMMAND",
            "GIT_ASKPASS",
            "GIT_DIR",
            "GIT_COMMON_DIR",
            "GIT_WORK_TREE",
            "GIT_INDEX_FILE",
            "GIT_CEILING_DIRECTORIES",
            REMOTE_ENV_PASSTHROUGH,
        ];
        let snapshot = EnvSnapshot {
            base: names
                .iter()
                .map(|name| ((*name).into(), "base".into()))
                .chain([(
                    OsString::from_vec(b"NON_UTF8_\xff".to_vec()),
                    OsString::from_vec(vec![0xff]),
                )])
                .collect(),
            forced: names
                .iter()
                .map(|name| ((*name).into(), "forced".into()))
                .collect(),
        };
        let expected: BTreeMap<OsString, Option<OsString>> = [
            ("PATH", "/usr/bin:/bin"),
            ("LANG", "C"),
            ("LC_ALL", "C"),
            ("GIT_CONFIG_NOSYSTEM", "1"),
            ("GIT_CONFIG_SYSTEM", "/dev/null"),
            ("GIT_CONFIG_GLOBAL", "/dev/null"),
        ]
        .into_iter()
        .map(|(k, v)| (k.into(), Some(v.into())))
        .collect();
        for tool in [WorkspaceTool::Git, WorkspaceTool::Rsync] {
            for inherit_env in [EnvInheritance::Full, EnvInheritance::WithoutSecrets] {
                let opts = SpawnOptions {
                    cwd: PathBuf::from(OsString::from_vec(b"cwd with spaces_\xff".to_vec())),
                    env: names
                        .iter()
                        .map(|name| ((*name).into(), "overlay".into()))
                        .collect(),
                    inherit_env,
                    ..Default::default()
                };
                for snapshot in [None, Some(&snapshot)] {
                    let argv = args(&["first argument", "second", ""]);
                    let command = with_spawn_command(
                        workspace_tool_path(tool),
                        &argv,
                        &opts,
                        snapshot,
                        true,
                        |command| command,
                    );
                    let command = command.as_std();
                    assert_eq!(command.get_program(), workspace_tool_path(tool));
                    assert_eq!(
                        command.get_args().collect::<Vec<_>>(),
                        argv.iter().map(std::ffi::OsStr::new).collect::<Vec<_>>()
                    );
                    assert_eq!(command.get_current_dir(), Some(opts.cwd.as_path()));
                    assert_eq!(
                        command
                            .get_envs()
                            .map(|(k, v)| (k.to_owned(), v.map(ToOwned::to_owned)))
                            .collect::<BTreeMap<_, _>>(),
                        expected
                    );
                }
            }
        }
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn workspace_tools_isolate_benign_global_configuration() {
        let dir = tempfile::tempdir().unwrap();
        let config = dir.path().join("benign config");
        std::fs::write(&config, "[w3]\n marker = visible\n").unwrap();
        let config = config.to_str().unwrap().to_owned();
        let snapshot = SnapshotEnvProcessManager::new(EnvSnapshot {
            base: vec![("GIT_CONFIG_GLOBAL".into(), config.clone().into())],
            forced: vec![("GIT_CONFIG_GLOBAL".into(), config.clone())],
        });
        for manager in [&SystemProcessManager as &dyn ProcessManager, &snapshot] {
            let mut child = manager
                .spawn_workspace_tool(
                    WorkspaceTool::Git,
                    &args(&["config", "--global", "--get", "w3.marker"]),
                    SpawnOptions {
                        cwd: dir.path().to_path_buf(),
                        env: [("GIT_CONFIG_GLOBAL".into(), config.clone())].into(),
                        ..Default::default()
                    },
                )
                .unwrap();
            let mut output = String::new();
            child
                .stdout
                .take()
                .unwrap()
                .read_to_string(&mut output)
                .await
                .unwrap();
            assert_eq!(child.exit.wait().await.code, Some(1));
            assert!(output.is_empty());
            // Ordinary launch still accepts the same benign overlay.
            let mut child = manager
                .spawn(
                    "/usr/bin/git",
                    &args(&["config", "--global", "--get", "w3.marker"]),
                    SpawnOptions {
                        cwd: dir.path().to_path_buf(),
                        env: [("GIT_CONFIG_GLOBAL".into(), config.clone())].into(),
                        ..Default::default()
                    },
                )
                .unwrap();
            let mut output = String::new();
            child
                .stdout
                .take()
                .unwrap()
                .read_to_string(&mut output)
                .await
                .unwrap();
            assert!(child.exit.wait().await.success());
            assert_eq!(output, "visible\n");
        }
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn workspace_tools_preserve_cwd_and_individual_arguments() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("input with spaces"), "").unwrap();
        let dest = dir.path().join("destination with spaces");
        std::fs::create_dir(&dest).unwrap();
        let manager = SnapshotEnvProcessManager::new(EnvSnapshot::default());
        let mut child = manager
            .spawn_workspace_tool(
                WorkspaceTool::Git,
                &args(&["hash-object", "--", "input with spaces"]),
                spawn_options_in(dir.path()),
            )
            .unwrap();
        let mut output = String::new();
        child
            .stdout
            .take()
            .unwrap()
            .read_to_string(&mut output)
            .await
            .unwrap();
        assert!(child.exit.wait().await.success());
        assert_eq!(output, "e69de29bb2d1d6434b8b29ae775ad8c2e48c5391\n");
        let child = manager
            .spawn_workspace_tool(
                WorkspaceTool::Rsync,
                &args(&["-a", "--", "input with spaces", "destination with spaces/"]),
                spawn_options_in(dir.path()),
            )
            .unwrap();
        assert!(child.exit.wait().await.success());
        assert_eq!(std::fs::read(dest.join("input with spaces")).unwrap(), b"");
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn workspace_tool_gate_and_work_lease_cover_pipes_through_reaping() {
        use crate::process::gate::{
            SpawnObservation, SpawnObserver, SpawnSite, SpawnStage, SpawnWork, reserve_observed,
        };
        use std::sync::{Mutex, PoisonError};
        use tokio::io::AsyncWriteExt;
        #[derive(Default)]
        struct Observer(Mutex<Vec<SpawnStage>>);
        impl SpawnObserver for Observer {
            fn observe(&self, event: SpawnObservation) {
                self.0
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .push(event.stage);
            }
        }
        let work = Arc::new(SpawnWork::default());
        let manager =
            SnapshotEnvProcessManager::new(EnvSnapshot::default()).with_spawn_work(work.clone());
        let observer = Arc::new(Observer::default());
        let reservation = reserve_observed(SpawnSite::Workspace, Some(observer.clone())).await;
        let mut child = reservation
            .run(|| {
                manager.spawn_workspace_tool(
                    WorkspaceTool::Git,
                    &args(&["hash-object", "--stdin"]),
                    SpawnOptions {
                        stdin: StdioMode::Pipe,
                        ..Default::default()
                    },
                )
            })
            .unwrap();
        let mut guard = GroupKillGuard::new(&manager, child.pid);
        assert_eq!(
            *observer.0.lock().unwrap(),
            [SpawnStage::Waiting, SpawnStage::Entered]
        );
        assert!(!work.is_idle());
        assert_eq!(
            nix::unistd::getpgid(Some(Pid::from_raw(child.pid as i32)))
                .unwrap()
                .as_raw() as u32,
            child.pid
        );
        let mut stdin = child.stdin.take().unwrap();
        stdin.write_all(b"abc").await.unwrap();
        stdin.shutdown().await.unwrap();
        drop(stdin);
        let mut output = String::new();
        child
            .stdout
            .take()
            .unwrap()
            .read_to_string(&mut output)
            .await
            .unwrap();
        assert_eq!(output, "f2ba8f84ab5c1bce84a7b441cb1959cfc7093b7f\n");
        let mut stderr = String::new();
        child
            .stderr
            .take()
            .unwrap()
            .read_to_string(&mut stderr)
            .await
            .unwrap();
        assert!(stderr.is_empty());
        assert!(child.exit.wait().await.success());
        guard.disarm();
        tokio::time::timeout(Duration::from_secs(10), work.wait_idle())
            .await
            .unwrap();
        assert!(!manager.is_alive(child.pid));
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn workspace_tool_drop_retains_child_and_lease_until_signal_and_reap() {
        use crate::process::gate::SpawnWork;
        let work = Arc::new(SpawnWork::default());
        let manager =
            SnapshotEnvProcessManager::new(EnvSnapshot::default()).with_spawn_work(work.clone());
        let mut child = manager
            .spawn_workspace_tool(
                WorkspaceTool::Git,
                &args(&["hash-object", "--stdin"]),
                SpawnOptions {
                    stdin: StdioMode::Pipe,
                    ..Default::default()
                },
            )
            .unwrap();
        let stdin = child.stdin.take().unwrap();
        let pid = child.pid;
        let exit = child.exit.clone();
        let mut guard = GroupKillGuard::new(&manager, pid);
        drop(child);
        assert!(manager.is_alive(pid));
        assert!(!work.is_idle());
        manager.kill_with_grace(pid, Duration::from_secs(2)).await;
        assert_eq!(exit.wait().await.signal, Some(15));
        guard.disarm();
        drop(stdin);
        tokio::time::timeout(Duration::from_secs(10), work.wait_idle())
            .await
            .unwrap();
        assert!(!manager.is_alive(pid));
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn workspace_tool_setup_failure_and_sealed_admission_fail_closed() {
        use crate::process::gate::{SpawnSite, SpawnWork, reserve_spawn};
        let dir = tempfile::tempdir().unwrap();
        let work = Arc::new(SpawnWork::default());
        let manager =
            SnapshotEnvProcessManager::new(EnvSnapshot::default()).with_spawn_work(work.clone());
        for tool in [WorkspaceTool::Git, WorkspaceTool::Rsync] {
            assert!(
                manager
                    .spawn_workspace_tool(
                        tool,
                        &args(&["--version"]),
                        spawn_options_in(dir.path().join("missing"))
                    )
                    .is_err()
            );
            assert!(work.is_idle());
        }
        work.seal();
        for tool in [WorkspaceTool::Git, WorkspaceTool::Rsync] {
            let reservation = reserve_spawn(SpawnSite::Workspace).await;
            assert!(
                reservation
                    .run(|| manager.spawn_workspace_tool(
                        tool,
                        &args(&["--version"]),
                        SpawnOptions::default()
                    ))
                    .is_err()
            );
            assert!(work.is_idle());
        }
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn workspace_tool_admission_remains_single_use_and_manager_specific() {
        use crate::process::gate::{SpawnDomain, SpawnWork, TrackedSpawnAdmission};
        use orch_core::process::SpawnAdmission;
        let work = Arc::new(SpawnWork::default());
        let other = Arc::new(SpawnWork::default());
        let admission = TrackedSpawnAdmission::new(SpawnDomain::default(), work.clone());
        let manager =
            SnapshotEnvProcessManager::new(EnvSnapshot::default()).with_spawn_work(work.clone());
        let other_manager =
            SnapshotEnvProcessManager::new(EnvSnapshot::default()).with_spawn_work(other.clone());
        let mut reservation = admission.reserve().await;
        assert!(reservation.try_admit());
        work.seal();
        other.seal();
        let child = {
            let _scope = reservation.enter();
            assert!(
                other_manager
                    .spawn_workspace_tool(
                        WorkspaceTool::Git,
                        &args(&["--version"]),
                        SpawnOptions::default()
                    )
                    .is_err()
            );
            let child = manager
                .spawn_workspace_tool(
                    WorkspaceTool::Git,
                    &args(&["--version"]),
                    SpawnOptions::default(),
                )
                .unwrap();
            assert!(
                manager
                    .spawn_workspace_tool(
                        WorkspaceTool::Rsync,
                        &args(&["--version"]),
                        SpawnOptions::default()
                    )
                    .is_err()
            );
            child
        };
        assert!(child.exit.wait().await.success());
        tokio::time::timeout(Duration::from_secs(10), work.wait_idle())
            .await
            .unwrap();
        assert!(other.is_idle());
    }

    #[tokio::test]
    async fn spawn_pipes_stdout_and_reports_the_exit_code() {
        let pm = SystemProcessManager::new();
        let mut child = pm
            .spawn(
                "sh",
                &sh("printf 'hello\\n'; exit 3"),
                SpawnOptions::default(),
            )
            .expect("spawn");

        let mut out = String::new();
        child
            .stdout
            .take()
            .expect("stdout is piped")
            .read_to_string(&mut out)
            .await
            .expect("read");
        assert_eq!(out, "hello\n");

        let outcome = child.exit.wait().await;
        assert_eq!(outcome.code, Some(3));
        assert_eq!(outcome.signal, None);
    }

    #[tokio::test]
    async fn stdin_is_ignored_by_default_and_piped_on_request() {
        let pm = SystemProcessManager::new();
        let child = pm
            .spawn("sh", &sh("exit 0"), SpawnOptions::default())
            .expect("spawn");
        assert!(child.stdin.is_none());

        let child = pm
            .spawn(
                "sh",
                &sh("exit 0"),
                SpawnOptions {
                    stdin: StdioMode::Pipe,
                    ..Default::default()
                },
            )
            .expect("spawn");
        assert!(child.stdin.is_some());
    }

    #[tokio::test]
    async fn the_environment_is_inherited_and_overlaid() {
        let pm = SystemProcessManager::new();
        let mut env = BTreeMap::new();
        env.insert("ORCH_TEST_OVERLAY".to_owned(), "overlaid".to_owned());

        let mut child = pm
            .spawn(
                "sh",
                &sh("printf '%s %s' \"$ORCH_TEST_OVERLAY\" \"${PATH:+has-path}\""),
                SpawnOptions {
                    env,
                    ..Default::default()
                },
            )
            .expect("spawn");

        let mut out = String::new();
        child
            .stdout
            .take()
            .expect("stdout")
            .read_to_string(&mut out)
            .await
            .expect("read");
        assert_eq!(out, "overlaid has-path");
    }

    #[tokio::test]
    async fn a_snapshot_spawn_sees_only_the_snapshot_overlay_and_forced_routing() {
        // HOME is in this process's environment but not in the snapshot; the
        // overlay cannot override forced routing.
        let pm = SnapshotEnvProcessManager::new(EnvSnapshot {
            base: vec![
                (OsString::from("PATH"), OsString::from("/usr/bin:/bin")),
                (OsString::from("HF_TOKEN"), OsString::from("owner-token")),
            ],
            forced: vec![(
                "ORCH_SOCKET".to_owned(),
                "/p/.orchestry/run/orch.sock".to_owned(),
            )],
        });
        let mut env = BTreeMap::new();
        env.insert("ORCH_AGENT_ID".to_owned(), "agt_1".to_owned());
        env.insert("ORCH_SOCKET".to_owned(), "/elsewhere.sock".to_owned());
        let script = "printf '%s|%s|%s|%s|%s' \"${HOME:-unset}\" \"$PATH\" \"$ORCH_AGENT_ID\" \"$ORCH_SOCKET\" \"${HF_TOKEN:-unset}\"";
        let read = |mut child: SpawnedChild| async move {
            let mut out = String::new();
            child
                .stdout
                .take()
                .expect("stdout")
                .read_to_string(&mut out)
                .await
                .expect("read");
            out
        };
        let child = pm
            .spawn(
                "/bin/sh",
                &sh(script),
                SpawnOptions {
                    env: env.clone(),
                    ..Default::default()
                },
            )
            .expect("spawn");
        assert_eq!(
            read(child).await,
            "unset|/usr/bin:/bin|agt_1|/p/.orchestry/run/orch.sock|owner-token"
        );

        // Remote-submitted work still drops secrets, from the snapshot.
        let child = pm
            .spawn(
                "/bin/sh",
                &sh(script),
                SpawnOptions {
                    env,
                    inherit_env: EnvInheritance::WithoutSecrets,
                    ..Default::default()
                },
            )
            .expect("spawn");
        assert!(read(child).await.ends_with("|unset"));
    }

    #[tokio::test]
    async fn the_cwd_is_applied() {
        let dir = tempfile::tempdir().expect("tempdir");
        let canonical = dir.path().canonicalize().expect("canonicalize");
        let pm = SystemProcessManager::new();
        let mut child = pm
            .spawn("sh", &sh("pwd -P"), spawn_options_in(&canonical))
            .expect("spawn");

        let mut out = String::new();
        child
            .stdout
            .take()
            .expect("stdout")
            .read_to_string(&mut out)
            .await
            .expect("read");
        assert_eq!(out.trim_end(), canonical.to_string_lossy());
    }

    #[tokio::test]
    async fn a_missing_binary_fails_with_the_ts_message() {
        let pm = SystemProcessManager::new();
        let err = pm
            .spawn("orch-definitely-not-a-binary", &[], SpawnOptions::default())
            .expect_err("spawn should fail");
        assert_eq!(
            err.to_string(),
            "Failed to spawn process: orch-definitely-not-a-binary"
        );
        assert_eq!(err.exit_code(), 1);
    }

    #[tokio::test]
    async fn spawn_creates_a_new_process_group_led_by_the_child() {
        let pm = SystemProcessManager::new();
        let mut child = pm
            .spawn(
                "sh",
                // Just enough output to know the child is up; the group is
                // then read with `getpgid`, not parsed out of `ps`. The two
                // flakes that cost us a morning — `ps -o pgid=` dropping its
                // column padding at a 7-digit pid, and the empty `pgid` that
                // left behind — are both artifacts of the parsing rather than
                // of process groups.
                &sh("printf 'up\\n'; sleep 30"),
                SpawnOptions::default(),
            )
            .expect("spawn");

        let mut up = [0u8; 3];
        child
            .stdout
            .as_mut()
            .expect("stdout")
            .read_exact(&mut up)
            .await
            .expect("read");

        // node's `detached: true`: the child leads a group of its own, which
        // is what makes `kill(-pid)` reach the whole tree.
        let pgid = nix::unistd::getpgid(Some(Pid::from_raw(child.pid as i32))).expect("pgid");
        assert_eq!(pgid.as_raw() as u32, child.pid);
        assert_ne!(
            pgid.as_raw() as u32,
            std::process::id(),
            "the child must not share our group"
        );

        pm.kill(child.pid, Signal::Kill);
        assert!(wait_until_dead(&pm, child.pid).await);
    }

    #[tokio::test]
    async fn is_alive_tracks_a_real_process() {
        let pm = SystemProcessManager::new();
        let child = pm
            .spawn("sleep", &args(&["30"]), SpawnOptions::default())
            .expect("spawn");

        assert!(pm.is_alive(child.pid));
        pm.kill(child.pid, Signal::Kill);
        assert!(wait_until_dead(&pm, child.pid).await);
    }

    #[test]
    fn is_alive_is_true_for_our_own_pid_and_false_for_a_free_one() {
        let pm = SystemProcessManager::new();
        assert!(pm.is_alive(std::process::id()));
        assert!(!pm.is_alive(999_000_001));
    }

    #[test]
    fn only_a_single_positive_process_id_is_signalable() {
        assert_eq!(signal_target(1), Some(1));
        assert_eq!(signal_target(i32::MAX as u32), Some(i32::MAX));
        // `kill(0, …)` means the caller's own process group.
        assert_eq!(signal_target(0), None);
        // These wrap to a negative `i32`, which `kill(2)` reads as a process
        // group — `u32::MAX` becomes `-1`, "every process we may signal".
        assert_eq!(signal_target(u32::MAX), None);
        assert_eq!(signal_target(i32::MAX as u32 + 1), None);
    }

    #[test]
    fn a_pid_that_is_not_a_process_is_never_alive() {
        let pm = SystemProcessManager::new();
        // `kill(0, 0)` *succeeds* — our own group exists — so without the
        // guard this reports `true` and reconcile waits on the running entry
        // forever. Both values are reachable: `state.running` is JSON on disk.
        assert!(!pm.is_alive(0));
        assert!(!pm.is_alive(u32::MAX));
    }

    #[tokio::test]
    async fn signalling_a_non_process_pid_does_not_signal_us() {
        let pm = SystemProcessManager::new();
        // Without the guard, each of these sends the signal to a process
        // *group*: pid 0 is our own, and `u32::MAX` wraps to -1. This test
        // then does not fail — it terminates the test runner, which is the
        // only way a mistake of this shape can announce itself.
        pm.kill(0, Signal::Term);
        pm.kill(u32::MAX, Signal::Term);
        pm.kill_with_grace(0, Duration::from_millis(50)).await;

        assert!(
            pm.is_alive(std::process::id()),
            "we signalled our own process group"
        );
    }

    #[test]
    fn killing_a_dead_pid_does_not_panic() {
        let pm = SystemProcessManager::new();
        pm.kill(999_000_002, Signal::Term);
        pm.kill(999_000_002, Signal::Kill);
    }

    #[tokio::test]
    async fn kill_with_grace_returns_immediately_for_a_dead_pid() {
        let pm = SystemProcessManager::new();
        let started = Instant::now();
        pm.kill_with_grace(999_000_003, DEFAULT_KILL_GRACE).await;
        assert!(started.elapsed() < Duration::from_secs(1));
    }

    #[tokio::test]
    async fn kill_with_grace_terminates_a_cooperative_process() {
        let pm = SystemProcessManager::new();
        let child = pm
            .spawn("sleep", &args(&["60"]), SpawnOptions::default())
            .expect("spawn");

        pm.kill_with_grace(child.pid, Duration::from_secs(2)).await;
        assert!(wait_until_dead(&pm, child.pid).await);
        assert_eq!(child.exit.wait().await.signal, Some(15));
    }

    #[tokio::test]
    async fn kill_with_grace_sigkills_a_process_that_ignores_sigterm() {
        let pm = SystemProcessManager::new();
        let mut child = pm
            .spawn(
                "sh",
                // The loop keeps the shell itself in control, so the signal
                // disposition is the shell's rather than `sleep`'s.
                &sh("trap '' TERM; printf 'up\\n'; while :; do sleep 0.05; done"),
                SpawnOptions::default(),
            )
            .expect("spawn");

        // Wait for the trap to be installed; a SIGTERM that lands before it
        // would simply kill the shell.
        let mut up = [0u8; 3];
        child
            .stdout
            .as_mut()
            .expect("stdout")
            .read_exact(&mut up)
            .await
            .expect("read");

        pm.kill_with_grace(child.pid, Duration::from_millis(300))
            .await;
        assert!(wait_until_dead(&pm, child.pid).await);
        assert_eq!(child.exit.wait().await.signal, Some(9));
    }

    #[tokio::test]
    async fn the_group_kill_reaps_the_children_of_the_child() {
        let pm = SystemProcessManager::new();
        let child = pm
            .spawn(
                "sh",
                // Every child is forked **before** `up`, and the shell then
                // `wait`s — a builtin, so it forks nothing more. That ordering
                // is the whole point.
                //
                // With a trailing foreground `sleep 30` instead, the shell was
                // still forking when the kill arrived, and a child created
                // between `kill(-pgid, SIGTERM)` and the shell's death inherits
                // the group *without* having been signalled: `kill_with_grace`
                // returns as soon as the direct child is gone and never sends
                // the SIGKILL. That is how `kill_with_grace` behaves,
                // so the implementation is right and
                // the test's premise was wrong — it asserted a stronger
                // property than a group kill actually provides.
                //
                // Measured, from a preserved gate log: `pid … state S ppid 1
                // pgid <target>` — a live, reparented, never-signalled
                // grandchild. Load-dependent, which is why it only ever
                // appeared in a cold gate.
                &sh("sleep 30 & sleep 30 & sleep 30 & printf 'up\\n'; wait"),
                SpawnOptions::default(),
            )
            .expect("spawn");

        // Wait for the grandchildren to exist.
        let mut out = [0u8; 3];
        let mut stdout = child.stdout.expect("stdout");
        stdout.read_exact(&mut out).await.expect("read");

        pm.kill_with_grace(child.pid, Duration::from_secs(2)).await;
        assert!(wait_until_dead(&pm, child.pid).await);

        // Nothing *live* may be left in the group.
        //
        // This used to poll `kill(-pgid, 0)` until it failed, which meant
        // waiting for the group to be completely empty — and that call
        // succeeds for a **zombie** as well as a running process, so the test
        // was really waiting on init to reap the orphaned grandchildren.
        // Nothing here controls that, and it flaked at roughly 1 in 10
        // full-workspace runs while saying only "the group outlived the kill",
        // which does not distinguish a broken kill from slow reaping.
        //
        // A zombie means the kill worked. A live member means it did not, and
        // that is a product bug the assertion must still catch — so the check
        // is on live members, and the budget stays well under the 30 s the
        // children would live for on their own. Shortening *their* lifetime
        // instead would let a missed signal expire by itself and quietly turn
        // this assertion into a no-op.
        if let Err(survivors) = wait_for_no_live_members(child.pid, Duration::from_secs(10)).await {
            panic!(
                "the group kill left {} live process(es) behind, so it did not reach the \
                 whole group: {}",
                survivors.len(),
                describe(&survivors)
            );
        }
    }
}
