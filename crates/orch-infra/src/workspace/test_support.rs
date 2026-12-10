//! A `ProcessManager` for tests: records every spawn and either runs the real
//! command, plays back a scripted outcome through a real `sh`, or fails to spawn.

use std::path::PathBuf;
use std::process::Stdio;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use orch_core::process::{
    ExitSignal, GroupSignal, ProcessManager, Signal, SpawnOptions, SpawnedChild,
};
use orch_core::{Error, Result};
use std::time::Duration;

pub(super) enum Behavior {
    Real,
    Script {
        stdout: &'static str,
        stderr: &'static str,
        code: i32,
    },
    SpawnError(&'static str),
    /// Writes `bytes` NUL bytes, then keeps the pipes open for `seconds`.
    Stall {
        bytes: usize,
        seconds: u32,
    },
    /// Leads its own process group, leaves a background member holding that
    /// group for `seconds` with its pipes closed, prints the member's pid and
    /// exits at once.
    Lingering {
        seconds: u32,
    },
}

pub(super) type Handler = Box<dyn Fn(&str, &[String]) -> Behavior + Send + Sync>;

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Call {
    pub command: String,
    pub args: Vec<String>,
    pub cwd: PathBuf,
}

pub(super) struct TestProcessManager {
    handler: Handler,
    calls: Mutex<Vec<Call>>,
    pids: Mutex<Vec<u32>>,
    pid_signals: Mutex<Vec<(u32, Signal)>>,
    exits: Mutex<Vec<(u32, ExitSignal)>>,
    /// Whether the owners of this manager's children deliver a signal request.
    kills: Arc<AtomicBool>,
}

impl TestProcessManager {
    pub(super) fn real() -> Self {
        Self::with(|_, _| Behavior::Real)
    }

    pub(super) fn with(
        handler: impl Fn(&str, &[String]) -> Behavior + Send + Sync + 'static,
    ) -> Self {
        Self {
            handler: Box::new(handler),
            calls: Mutex::new(Vec::new()),
            pids: Mutex::new(Vec::new()),
            pid_signals: Mutex::new(Vec::new()),
            exits: Mutex::new(Vec::new()),
            kills: Arc::new(AtomicBool::new(false)),
        }
    }

    /// Let the children this manager spawned be signalled through their
    /// owner (their leader only; fixture children do not lead process groups).
    /// Without this the owner refuses every signal request, as a system that
    /// cannot deliver one would, until `end_tool` ends the child.
    pub(super) fn killing(self) -> Self {
        self.kills.store(true, Ordering::SeqCst);
        self
    }

    /// End a tool this manager spawned, through its owner like any other
    /// signal: the owners start delivering, and the request is the one a
    /// production caller would send. Never a numeric pid.
    pub(super) async fn end_tool(&self, pid: u32) {
        self.kills.store(true, Ordering::SeqCst);
        let exit = self
            .exits
            .lock()
            .unwrap()
            .iter()
            .find(|(candidate, _)| *candidate == pid)
            .map(|(_, exit)| exit.clone())
            .expect("a tool this manager spawned");
        assert_eq!(
            exit.signal_group(Signal::Kill).outcome().await,
            GroupSignal::Delivered
        );
        assert_eq!(exit.wait().await.signal, Some(9));
    }

    pub(super) fn pids(&self) -> Vec<u32> {
        self.pids.lock().unwrap().clone()
    }

    /// Every pid-keyed `kill` this manager was asked for.
    pub(super) fn pid_signals(&self) -> Vec<(u32, Signal)> {
        self.pid_signals.lock().unwrap().clone()
    }

    pub(super) fn calls(&self) -> Vec<Call> {
        self.calls.lock().unwrap().clone()
    }

    /// `command arg arg` lines, for compact assertions.
    pub(super) fn lines(&self) -> Vec<String> {
        self.calls()
            .iter()
            .map(|c| format!("{} {}", c.command, c.args.join(" ")))
            .collect()
    }
}

#[async_trait]
impl ProcessManager for TestProcessManager {
    fn is_alive(&self, _pid: u32) -> bool {
        true
    }

    /// Records the request and signals nothing. A workspace tool is signalled
    /// only through its owner, so tests assert that this stays empty.
    fn kill(&self, pid: u32, signal: Signal) {
        self.pid_signals.lock().unwrap().push((pid, signal));
    }

    async fn kill_with_grace(&self, _pid: u32, _grace: Duration) {}

    fn spawn(&self, command: &str, args: &[String], opts: SpawnOptions) -> Result<SpawnedChild> {
        self.launch(command, args, opts, false)
    }

    fn spawn_workspace_tool(
        &self,
        tool: orch_core::process::WorkspaceTool,
        args: &[String],
        opts: SpawnOptions,
    ) -> Result<SpawnedChild> {
        let command = match tool {
            orch_core::process::WorkspaceTool::Git => "/usr/bin/git",
            orch_core::process::WorkspaceTool::Rsync => "/usr/bin/rsync",
        };
        self.launch(command, args, opts, true)
    }
}

impl TestProcessManager {
    fn launch(
        &self,
        command: &str,
        args: &[String],
        opts: SpawnOptions,
        tool: bool,
    ) -> Result<SpawnedChild> {
        self.calls.lock().unwrap().push(Call {
            command: command.to_owned(),
            args: args.to_vec(),
            cwd: opts.cwd.clone(),
        });
        let behavior = (self.handler)(
            if tool && command == "/usr/bin/git" {
                "git"
            } else {
                command
            },
            args,
        );
        let scripted = matches!(
            &behavior,
            Behavior::Script { .. } | Behavior::Stall { .. } | Behavior::Lingering { .. }
        );
        let lingering = matches!(&behavior, Behavior::Lingering { .. });
        let mut cmd = match behavior {
            Behavior::SpawnError(message) => return Err(Error::other(message)),
            Behavior::Real => {
                let mut c = tokio::process::Command::new(command);
                c.args(args);
                c
            }
            Behavior::Script { .. } | Behavior::Stall { .. } | Behavior::Lingering { .. } => {
                let mut c = tokio::process::Command::new("sh");
                match behavior {
                    Behavior::Lingering { seconds } => {
                        c.args([
                            "-c",
                            "sleep \"$0\" >/dev/null 2>&1 </dev/null & echo $!",
                            &seconds.to_string(),
                        ]);
                    }
                    Behavior::Stall { bytes, seconds } => {
                        c.args([
                            "-c",
                            "head -c \"$0\" /dev/zero; exec sleep \"$1\"",
                            &bytes.to_string(),
                            &seconds.to_string(),
                        ]);
                    }
                    Behavior::Script {
                        stdout,
                        stderr,
                        code,
                    } => {
                        // argv cannot contain NUL; git's exact-ref fixtures can. Escape
                        // only for printf's data operand, preserving literal backslashes.
                        let stdout = stdout.replace('\\', "\\\\").replace('\0', "\\0000");
                        let stderr = stderr.replace('\\', "\\\\").replace('\0', "\\0000");
                        c.args([
                            "-c",
                            "printf %b \"$0\"; printf %b \"$1\" >&2; exit $2",
                            &stdout,
                            &stderr,
                            &code.to_string(),
                        ]);
                    }
                    _ => unreachable!(),
                }
                c
            }
        };
        if !scripted {
            cmd.current_dir(&opts.cwd);
        }
        if lingering {
            cmd.process_group(0);
        }
        if tool {
            cmd.env_clear()
                .env("PATH", "/usr/bin:/bin")
                .env("LANG", "C")
                .env("LC_ALL", "C")
                .env("GIT_CONFIG_NOSYSTEM", "1")
                .env("GIT_CONFIG_SYSTEM", "/dev/null")
                .env("GIT_CONFIG_GLOBAL", "/dev/null");
        }
        let mut child = cmd
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .map_err(|e| Error::other(e.to_string()))?;
        let (owner, exit) = ExitSignal::owned_channel();
        let stdout = child.stdout.take();
        let stderr = child.stderr.take();
        let pid = child.id().unwrap_or(0);
        self.pids.lock().unwrap().push(pid);
        self.exits.lock().unwrap().push((pid, exit.clone()));
        let kills = Arc::clone(&self.kills);
        tokio::spawn(crate::process::manager::supervise(
            owner,
            child,
            move |child, signal| {
                if kills.load(Ordering::SeqCst) {
                    crate::process::manager::deliver_group(child, signal)
                } else {
                    GroupSignal::Failed
                }
            },
        ));
        Ok(SpawnedChild::from_tokio(pid, stdout, stderr, None, exit))
    }
}
