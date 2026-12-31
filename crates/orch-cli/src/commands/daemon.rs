//! Explicit owner lifecycle and socket-only control commands (PR 1).
use clap::{Args, Subcommand, ValueEnum};
use orch_client::ClientConfig;
use orch_proto::ops::args::DispatchSwitch;
use std::process::ExitCode;

#[derive(Debug, Args)]
pub struct DaemonCmd {
    #[command(subcommand)]
    pub command: DaemonSub,
}

#[derive(Debug, Subcommand)]
pub enum DaemonSub {
    /// Start the project daemon explicitly
    Start(StartArgs),
    /// Show live daemon status
    Status,
    /// Stop and reconcile the project daemon, including across version skew
    Stop,
    /// Enable or disable future automatic dispatch
    Dispatch {
        #[arg(value_enum)]
        mode: Switch,
    },
}

#[derive(Debug, Clone, Copy, ValueEnum)]
pub enum Switch {
    On,
    Off,
}

#[derive(Debug, Args)]
pub struct StartArgs {
    #[arg(long)]
    pub detach: bool,
    #[arg(long, value_enum, default_value = "off")]
    pub dispatch: Switch,
    #[arg(long)]
    pub from_agent: bool,
    #[command(flatten)]
    pub peer: crate::tree::PeerFlags,
}

/// `orch serve` / `orch run --watch`: an explicit foreground start with
/// dispatch ON. `from_agent` is the same override `daemon start` takes (R31).
pub fn foreground(
    cli: &crate::tree::Cli,
    peer: &crate::tree::PeerFlags,
    from_agent: bool,
    cwd: &std::path::Path,
) -> ExitCode {
    let result = run(cli, &foreground_command(peer, from_agent), cwd);
    if result == ExitCode::from(4) {
        eprintln!("    {}", already_running_hint(peer));
    }
    result
}

/// What to do when a daemon already runs. Dispatch can be turned on in it,
/// but peer options are start options: a listener is never added to a
/// running daemon, so those need a restart.
fn already_running_hint(peer: &crate::tree::PeerFlags) -> &'static str {
    if peer.listen.is_some() || peer.peer_name.is_some() {
        "Peer options apply only at start. Use: orch daemon stop, then run this command again"
    } else {
        "Use: orch daemon dispatch on"
    }
}

fn foreground_command(peer: &crate::tree::PeerFlags, from_agent: bool) -> DaemonCmd {
    DaemonCmd {
        command: DaemonSub::Start(StartArgs {
            detach: false,
            dispatch: Switch::On,
            from_agent,
            peer: crate::tree::PeerFlags {
                listen: peer.listen.clone(),
                peer_name: peer.peer_name.clone(),
            },
        }),
    }
}

/// An explicit start from an agent's environment needs `--from-agent` (R31).
fn refused_in_agent_context(agent_context: bool, args: &StartArgs) -> bool {
    agent_context && !args.from_agent
}

/// The root a start serves: the project the client selects, so both follow the
/// one pointer. 1.0 state without a pointer is refused with the import hint.
/// `ORCH_SOCKET` may name a parent that does not exist yet, as in 1.0: the
/// daemon creates it private before it binds.
fn start_root(
    config: &ClientConfig,
    cwd: &std::path::Path,
) -> Result<Result<std::path::PathBuf, orch_daemon::DaemonError>, orch_client::ClientError> {
    let project = config.project_for_start()?;
    Ok(orch_daemon::select_project_root(Some(&project.root), cwd))
}

/// How long a stopped daemon start waits for blocking work its start-up
/// abandoned before the process exits regardless.
const START_RUNTIME_SHUTDOWN: std::time::Duration = std::time::Duration::from_secs(2);

pub fn run(cli: &crate::tree::Cli, args: &DaemonCmd, cwd: &std::path::Path) -> ExitCode {
    let config = match ClientConfig::from_env(cwd.to_path_buf())
        .and_then(|cfg| cfg.with_agent(cli.agent.as_deref()))
    {
        Ok(config) => config,
        Err(error) => {
            eprintln!("{}", error.render(false));
            return code(error.exit_code());
        }
    };
    // The lifecycle owns sanitization. Prepare before constructing Tokio so
    // every daemon child uses the owner's fixed environment snapshot (R21).
    let prepared = if let DaemonSub::Start(args) = &args.command {
        if refused_in_agent_context(config.agent_context, args) {
            eprintln!("  ✕ {}", orch_proto::error::START_REFUSED_IN_AGENT_CONTEXT);
            return ExitCode::from(2);
        }
        let project_root = match start_root(&config, cwd) {
            Ok(Ok(root)) => root,
            Ok(Err(error)) => return lifecycle_result(Err(error)),
            Err(error) => {
                eprintln!("{}", error.render(config.agent_context));
                return code(error.exit_code());
            }
        };
        let result = orch_daemon::prepare_start(orch_daemon::StartOptions {
            project_root,
            socket: config.socket.clone(),
            detach: args.detach,
            dispatch: match args.dispatch {
                Switch::On => orch_daemon::DispatchMode::On,
                Switch::Off => orch_daemon::DispatchMode::Off,
            },
            from_agent: args.from_agent,
            listen: args.peer.listen.clone(),
            peer_name: args.peer.peer_name.clone(),
        });
        match result {
            Ok(prepared) => {
                // A detached daemon's own warning goes to daemon.log; repeat
                // an explicit --listen here, where the owner sees it.
                if args.detach
                    && let Some(warning) = args
                        .peer
                        .listen
                        .as_deref()
                        .and_then(crate::commands::remote::exposure_warning)
                {
                    eprintln!("  ⚠ {warning}");
                }
                Some(prepared)
            }
            Err(error) => return lifecycle_result(Err(error)),
        }
    } else {
        None
    };
    let runtime = match tokio::runtime::Runtime::new() {
        Ok(runtime) => runtime,
        Err(error) => {
            eprintln!("  ✕ failed to start the async runtime: {error}");
            return ExitCode::from(1);
        }
    };
    if let Some(prepared) = prepared {
        let result = runtime.block_on(prepared.run());
        // A stop that won while start-up was stalled in a read abandoned the
        // blocking thread the kernel has not returned; dropping the runtime
        // would wait for it for ever, long after ownership was released.
        runtime.shutdown_timeout(START_RUNTIME_SHUTDOWN);
        return lifecycle_result(result);
    }
    let result = runtime.block_on(control(cli, &args.command, &config));
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("{}", error.render(config.agent_context));
            code(error.exit_code())
        }
    }
}

fn lifecycle_result(result: Result<orch_daemon::DaemonExit, orch_daemon::DaemonError>) -> ExitCode {
    match result {
        Ok(exit) => code(exit.code),
        Err(error) => {
            eprintln!(
                "  ✕ {}",
                orch_proto::path::escape_controls(&error.to_string())
            );
            code(error.exit_code())
        }
    }
}

async fn control(
    cli: &crate::tree::Cli,
    command: &DaemonSub,
    config: &ClientConfig,
) -> Result<(), orch_client::ClientError> {
    match command {
        DaemonSub::Stop => {
            let outcome = orch_client::stop(config).await?;
            render(cli, &outcome, "Daemon stopped cleanly")?;
        }
        DaemonSub::Status => {
            let status = orch_client::lane::Connection::connect(config)
                .await?
                .status()
                .await?;
            let text = format!(
                "orch daemon PID {} · dispatch {}\n  executable: {}\n  started: {}\n  version: orch {} protocol {}\n  sessions: {}/{}\n  ownership: {}\n  socket: {}\n  instance: {}\n  running tasks: {}",
                status.pid,
                if status.dispatch.dispatch_on {
                    "ON"
                } else {
                    "OFF"
                },
                status.executable.display_escaped(),
                orch_proto::path::escape_controls(&status.started_at),
                orch_proto::path::escape_controls(&status.binary),
                status.protocol,
                status.sessions,
                status.session_cap,
                match status.ownership {
                    orch_proto::ops::results::OwnershipStatus::Held => "held",
                    orch_proto::ops::results::OwnershipStatus::Lost =>
                        "LOST — stop and restart the daemon",
                },
                status.socket.display_escaped(),
                orch_proto::path::escape_controls(&status.instance),
                status.running_tasks.len()
            );
            render(cli, &status, &text)?;
        }
        DaemonSub::Dispatch { mode } => {
            let state = orch_client::lane::dispatch::DispatchConnection::connect(config)
                .await?
                .dispatch(match mode {
                    Switch::On => DispatchSwitch::On,
                    Switch::Off => DispatchSwitch::Off,
                })
                .await?;
            render(
                cli,
                &state,
                if state.dispatch_on {
                    "Dispatch ON"
                } else {
                    "Dispatch OFF"
                },
            )?;
        }
        DaemonSub::Start(_) => unreachable!("start is handled before client connection"),
    }
    Ok(())
}

fn render(
    cli: &crate::tree::Cli,
    value: &impl serde::Serialize,
    text: &str,
) -> Result<(), orch_client::ClientError> {
    let result = if cli.json {
        serde_json::to_string_pretty(value)
            .map(Some)
            .map_err(|_| ())
    } else if cli.yaml {
        serde_yaml_ng::to_string(value).map(Some).map_err(|_| ())
    } else {
        Ok(None)
    };
    match result {
        Ok(Some(output)) => println!("{output}"),
        Ok(None) if !cli.quiet => println!("{text}"),
        Ok(None) => {}
        Err(()) => {
            return Err(orch_client::ClientError::InvalidArguments(
                "cannot serialize daemon response".into(),
            ));
        }
    }
    Ok(())
}
fn code(code: i32) -> ExitCode {
    ExitCode::from(u8::try_from(code).unwrap_or(1))
}

#[cfg(all(test, target_os = "macos"))]
pub(crate) fn with_test_detached_stderr(root: &std::path::Path, run: impl FnOnce()) {
    orch_daemon::testing::with_detached_stderr(root, run)
        .expect("capture the real detached stderr sink");
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tree::PeerFlags;

    fn start(command: &DaemonCmd) -> &StartArgs {
        match &command.command {
            DaemonSub::Start(args) => args,
            other => panic!("expected a start, got {other:?}"),
        }
    }

    /// An invented project: a private `.orchestry/` with 1.0 state.
    fn legacy_project() -> tempfile::TempDir {
        use std::os::unix::fs::DirBuilderExt;
        let project = tempfile::tempdir().expect("a temporary project");
        let state = project.path().join(".orchestry");
        std::fs::DirBuilder::new()
            .mode(0o700)
            .create(&state)
            .expect("the state directory");
        std::fs::write(state.join("config.yml"), "{}\n").expect("the 1.0 config");
        project
    }

    fn config_of(project: &std::path::Path) -> ClientConfig {
        let mut config =
            ClientConfig::from_env(project.to_path_buf()).expect("a client configuration");
        config.project_root = Some(project.to_path_buf());
        config.socket = None;
        config
    }

    /// A start follows the pointer as every client does: 1.0 state without one
    /// gets the import hint instead of the file daemon.
    #[test]
    fn a_start_serves_only_the_pointed_project() {
        let project = legacy_project();
        let root = project.path().canonicalize().expect("the project");
        let refusal = start_root(&config_of(&root), &root).expect_err("no pointer");
        assert_eq!(refusal.exit_code(), 3);

        std::fs::write(root.join(".orch-project"), "prj_1\n").expect("the pointer");
        let selected = start_root(&config_of(&root), &root)
            .expect("the pointer is read")
            .expect("the root is selected");
        assert_eq!(selected, root);
    }

    /// 1.0's start contract: `ORCH_SOCKET` may name a parent that does not
    /// exist yet, the daemon creates it private. A client still needs the
    /// parent, and under a test socket root everything that exists on the
    /// way to the socket must stay inside it.
    #[test]
    fn a_start_admits_a_socket_whose_parent_does_not_exist_yet() {
        let project = legacy_project();
        let root = project.path().canonicalize().expect("the project");
        std::fs::write(root.join(".orch-project"), "prj_1\n").expect("the pointer");
        let sockets = tempfile::Builder::new()
            .prefix("sr-")
            .tempdir_in("/tmp")
            .expect("an invented test socket root");
        let base = sockets.path().canonicalize().expect("the socket root");
        let mut config = config_of(&root);
        let fresh = base.join("fresh/s");
        config.socket = Some(fresh.clone());
        config.test_socket_root = Some(base.clone());

        assert_eq!(
            start_root(&config, &root)
                .expect("the start selects")
                .expect("the root"),
            root
        );
        let dial = config.project().expect_err("a client needs the parent");
        assert_eq!(dial.exit_code(), 2, "{dial}");
        assert!(
            !base.join("fresh").exists(),
            "the selection creates nothing"
        );

        // The test root still confines the start.
        for socket in [
            std::path::PathBuf::from("/nonexistent/s"),
            base.join("../outside/s"),
            std::path::PathBuf::from("relative/s"),
        ] {
            config.socket = Some(socket.clone());
            let refused = start_root(&config, &root).expect_err("outside the test root");
            assert_eq!(refused.exit_code(), 2, "{}", socket.display());
        }
    }

    /// The foreground aliases start with dispatch ON, attached, and carry the
    /// override and peer flags through to the start the guard checks.
    #[test]
    fn foreground_command_forwards_the_override_and_peer_flags() {
        let peer = PeerFlags {
            listen: Some("127.0.0.1:7690".into()),
            peer_name: Some("n".into()),
        };
        for from_agent in [false, true] {
            let command = foreground_command(&peer, from_agent);
            let args = start(&command);
            assert_eq!(args.from_agent, from_agent);
            assert!(!args.detach);
            assert!(matches!(args.dispatch, Switch::On));
            assert_eq!(args.peer.listen, peer.listen);
            assert_eq!(args.peer.peer_name, peer.peer_name);
        }
    }

    /// Against a running daemon, a plain foreground start points at dispatch,
    /// one with peer options at a restart (it cannot add a listener).
    #[test]
    fn the_already_running_hint_asks_for_a_restart_only_for_peer_options() {
        let peer = |listen: Option<&str>, peer_name: Option<&str>| PeerFlags {
            listen: listen.map(str::to_owned),
            peer_name: peer_name.map(str::to_owned),
        };
        assert_eq!(
            already_running_hint(&peer(None, None)),
            "Use: orch daemon dispatch on"
        );
        for flags in [
            peer(Some("127.0.0.1:7690"), None),
            peer(None, Some("n")),
            peer(Some("127.0.0.1:7690"), Some("n")),
        ] {
            let hint = already_running_hint(&flags);
            assert!(hint.contains("orch daemon stop"), "{hint}");
            assert!(!hint.contains("dispatch on"), "{hint}");
        }
    }

    #[test]
    fn an_agent_context_start_is_refused_unless_from_agent() {
        let peer = PeerFlags {
            listen: None,
            peer_name: None,
        };
        let plain = foreground_command(&peer, false);
        let overridden = foreground_command(&peer, true);
        assert!(refused_in_agent_context(true, start(&plain)));
        assert!(!refused_in_agent_context(true, start(&overridden)));
        assert!(!refused_in_agent_context(false, start(&plain)));
        assert!(!refused_in_agent_context(false, start(&overridden)));
    }
}
