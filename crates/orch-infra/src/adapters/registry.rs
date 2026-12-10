//! Registry construction and the registration order.

use std::path::PathBuf;
use std::sync::Arc;

use orch_core::adapter::AdapterRegistry;
use orch_core::clock::Clock;
use orch_core::process::ProcessManager;

use super::cursor::CursorResolution;
use super::util::system_clock;
use super::{
    AntigravityAdapter, ClaudeAdapter, CodexAdapter, CursorAdapter, GrokAdapter, OpenCodeAdapter,
    PiAdapter, ShellAdapter,
};

/// Registration order, which is also `listKinds()` order and the `doctor`
/// probe order. The order is exact and observable — note it differs from
/// [`orch_domain::SUPPORTED_ADAPTERS`], which is the display order.
pub const REGISTRATION_ORDER: [&str; 8] = [
    "claude",
    "codex",
    "cursor",
    "shell",
    "opencode",
    "pi",
    "grok",
    "antigravity",
];

/// Every adapter, registered in [`REGISTRATION_ORDER`], on the system clock.
pub fn build_registry(process_manager: Arc<dyn ProcessManager>) -> AdapterRegistry {
    build_registry_with_clock(process_manager, system_clock())
}

/// Every adapter, registered in [`REGISTRATION_ORDER`], minting its timestamps
/// from `clock`.
///
/// Adapters stamp the `AgentEvent`s they parse out of a child's stdout, so
/// without this the container could inject a clock everywhere *except* the one
/// place a test reads event timestamps from. Each adapter already
/// takes `with_clock`; what this adds is a single place that applies it to all
/// eight, so a caller wanting the seam does not have to re-spell the
/// registration order — which is observable (`doctor` probes in it) and
/// would silently change if a second copy of it drifted.
pub fn build_registry_with_clock(
    process_manager: Arc<dyn ProcessManager>,
    clock: Arc<dyn Clock>,
) -> AdapterRegistry {
    build_registry_with_clock_and_spawn_domain(process_manager, clock, Default::default())
}

/// Assemble adapters with synthetic admission only for a ProcessManager that
/// never forks. The fail-closed check covers crate-internal real builders only;
/// external direct Command builders must never opt in. Only OpenCode effort
/// probes use the supplied domain; doctor/version probes remain process-wide.
pub fn build_registry_with_clock_and_spawn_domain(
    process_manager: Arc<dyn ProcessManager>,
    clock: Arc<dyn Clock>,
    domain: crate::process::gate::SpawnDomain,
) -> AdapterRegistry {
    build_registry_with_clock_spawn_domain_and_prompt_directory(
        process_manager,
        clock,
        domain,
        None,
    )
}

/// Assemble the same adapters with an optional private Claude prompt directory.
/// `None` preserves the runtime/temp directory resolution of the default registry.
pub fn build_registry_with_clock_spawn_domain_and_prompt_directory(
    process_manager: Arc<dyn ProcessManager>,
    clock: Arc<dyn Clock>,
    domain: crate::process::gate::SpawnDomain,
    claude_prompt_directory: Option<PathBuf>,
) -> AdapterRegistry {
    AdapterRegistryFactory::new(clock, domain, claude_prompt_directory).build(process_manager)
}

/// Builds related registries while preserving ordinary Cursor probe selection.
/// Each factory starts fresh; managers are supplied separately to each build.
pub struct AdapterRegistryFactory {
    clock: Arc<dyn Clock>,
    domain: crate::process::gate::SpawnDomain,
    claude_prompt_directory: Option<PathBuf>,
    cursor_resolution: Arc<CursorResolution>,
}

impl AdapterRegistryFactory {
    /// Start an independent family with fresh Cursor selection.
    pub fn new(
        clock: Arc<dyn Clock>,
        domain: crate::process::gate::SpawnDomain,
        claude_prompt_directory: Option<PathBuf>,
    ) -> Self {
        Self {
            clock,
            domain,
            claude_prompt_directory,
            cursor_resolution: Arc::new(CursorResolution::default()),
        }
    }

    /// Register all eight adapters on this manager, sharing only Cursor selection
    /// with other registries built by this factory. Construction never probes.
    pub fn build(&self, process_manager: Arc<dyn ProcessManager>) -> AdapterRegistry {
        let clock = Arc::clone(&self.clock);
        let domain = self.domain.clone();
        let claude_prompt_directory = self.claude_prompt_directory.clone();
        let pm = || Arc::clone(&process_manager);
        let tick = || Arc::clone(&clock);

        let mut registry = AdapterRegistry::new();
        registry.register(Arc::new(
            ClaudeAdapter::new(pm())
                .with_clock(tick())
                .with_system_prompt_directory(claude_prompt_directory),
        ));
        registry.register(Arc::new(CodexAdapter::new(pm()).with_clock(tick())));
        registry.register(Arc::new(
            CursorAdapter::with_resolution(pm(), Arc::clone(&self.cursor_resolution))
                .with_clock(tick()),
        ));
        registry.register(Arc::new(ShellAdapter::new(pm()).with_clock(tick())));
        registry.register(Arc::new(
            OpenCodeAdapter::new(pm())
                .with_clock(tick())
                .with_spawn_domain(domain),
        ));
        registry.register(Arc::new(PiAdapter::new(pm()).with_clock(tick())));
        registry.register(Arc::new(GrokAdapter::new(pm()).with_clock(tick())));
        registry.register(Arc::new(
            AntigravityAdapter::new(process_manager).with_clock(clock),
        ));
        registry
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use orch_core::test_support::FakeProcessManager;

    fn registry() -> AdapterRegistry {
        build_registry(Arc::new(FakeProcessManager::new()))
    }

    #[test]
    fn registers_every_adapter_in_the_contract_order() {
        assert_eq!(registry().kinds(), REGISTRATION_ORDER.to_vec());
    }

    #[test]
    fn every_registered_adapter_reports_its_own_kind() {
        for (kind, adapter) in REGISTRATION_ORDER.into_iter().zip(registry().list()) {
            assert_eq!(adapter.kind(), kind);
        }
    }

    #[test]
    fn covers_every_supported_adapter_kind() {
        let registry = registry();
        for adapter in orch_domain::SUPPORTED_ADAPTERS {
            assert!(
                registry.has(adapter.as_str()),
                "{adapter} is not registered"
            );
        }
        assert_eq!(registry.len(), orch_domain::SUPPORTED_ADAPTERS.len());
    }

    #[tokio::test]
    async fn the_injected_clock_reaches_the_events_an_adapter_mints() {
        use futures::stream::StreamExt;
        use orch_core::adapter::ExecuteParams;
        use orch_core::test_support::{FIXED_NOW_ISO, FixedClock};

        // The clock is only observable through a minted event, so the test
        // scripts a stdout line and reads the timestamp back off it. Without
        // this, `build_registry_with_clock` could accept a clock and quietly
        // drop it for some of the eight and nothing would notice.
        let processes = Arc::new(FakeProcessManager::new().with_stdout("hello from the child\n"));
        let clock: Arc<dyn Clock> = Arc::new(FixedClock::new());
        let registry = build_registry_with_clock(processes, clock);

        let adapter = registry.require("shell").expect("shell is registered");
        let handle = adapter
            .execute(ExecuteParams {
                prompt: "do the thing".to_owned(),
                system_prompt: None,
                workspace: std::path::PathBuf::from("."),
                env: Default::default(),
                inherit_env: Default::default(),
                config: orch_domain::AgentConfig {
                    command: Some("echo hello".to_owned()),
                    ..Default::default()
                },
                cancel: tokio_util::sync::CancellationToken::new(),
            })
            .expect("execute");

        let stamps: Vec<String> = handle
            .events
            .filter_map(|event| async move { event.ok().map(|event| event.timestamp) })
            .collect()
            .await;

        assert!(!stamps.is_empty(), "the adapter minted no events");
        for stamp in &stamps {
            assert_eq!(
                stamp, FIXED_NOW_ISO,
                "an adapter event carries a timestamp the injected clock did not mint"
            );
        }
    }

    #[test]
    fn an_unknown_kind_lists_the_available_ones() {
        let err = registry()
            .require("nope")
            .err()
            .expect("an unknown kind is an error");
        assert_eq!(
            err.to_string(),
            "Unknown adapter: \"nope\". Available: claude, codex, cursor, shell, opencode, pi, grok, antigravity"
        );
    }
}

#[cfg(test)]
mod family_tests {
    use super::*;
    use async_trait::async_trait;
    use futures::StreamExt;
    use orch_core::adapter::{Adapter, ExecuteParams};
    use orch_core::process::{Signal, SpawnOptions, SpawnedChild};
    use orch_core::test_support::{FakeProcessManager, FakeProcessManagerCall, FixedClock};
    use std::sync::Mutex;

    // Every child is an in-memory fake; failed probes are scripted spawn errors.
    struct ProbeManager {
        fake: FakeProcessManager,
        available: Mutex<Option<&'static str>>,
        probes: Mutex<Vec<String>>,
    }

    impl ProbeManager {
        fn new(available: Option<&'static str>) -> Arc<Self> {
            Arc::new(Self {
                fake: FakeProcessManager::new().with_stdout("agent 1.2.3\n"),
                available: Mutex::new(available),
                probes: Mutex::new(Vec::new()),
            })
        }
    }

    #[async_trait]
    impl ProcessManager for ProbeManager {
        fn is_alive(&self, pid: u32) -> bool {
            self.fake.is_alive(pid)
        }
        fn kill(&self, pid: u32, signal: Signal) {
            self.fake.kill(pid, signal);
        }
        async fn kill_with_grace(&self, pid: u32, grace: std::time::Duration) {
            self.fake.kill_with_grace(pid, grace).await;
        }
        fn spawn(
            &self,
            command: &str,
            args: &[String],
            opts: SpawnOptions,
        ) -> orch_core::Result<SpawnedChild> {
            if args == ["--version"] {
                self.probes.lock().unwrap().push(command.to_owned());
                if *self.available.lock().unwrap() != Some(command) {
                    return Err(orch_core::Error::invalid_arguments(
                        "synthetic missing executable",
                    ));
                }
            }
            self.fake.spawn(command, args, opts)
        }
    }

    fn factory() -> AdapterRegistryFactory {
        AdapterRegistryFactory::new(Arc::new(FixedClock::new()), Default::default(), None)
    }

    async fn execute(adapter: &dyn Adapter, pm: &FakeProcessManager, command: &str) {
        let handle = adapter
            .execute(ExecuteParams {
                prompt: "user prompt".to_owned(),
                system_prompt: Some("system prompt".to_owned()),
                workspace: PathBuf::from("/synthetic-workspace"),
                env: Default::default(),
                inherit_env: Default::default(),
                config: orch_domain::AgentConfig {
                    model: Some("test-model".to_owned()),
                    command: Some("must-not-select-this".to_owned()),
                    ..Default::default()
                },
                cancel: tokio_util::sync::CancellationToken::new(),
            })
            .expect("synthetic execution");
        let events: Vec<_> = handle.events.collect().await;
        assert!(events.iter().all(Result::is_ok));
        assert_eq!(
            pm.calls
                .matching(|call| matches!(call, FakeProcessManagerCall::Spawn { .. })),
            vec![FakeProcessManagerCall::Spawn {
                command: command.to_owned(),
                args: [
                    "-p",
                    "--output-format",
                    "stream-json",
                    "--workspace",
                    "/synthetic-workspace",
                    "--yolo",
                    "--trust",
                    "--model",
                    "test-model",
                    "system prompt\n\nuser prompt"
                ]
                .into_iter()
                .map(str::to_owned)
                .collect(),
                cwd: "/synthetic-workspace".to_owned(),
            }]
        );
    }

    #[tokio::test]
    async fn ordinary_fallback_reaches_related_launch_without_private_probe() {
        let factory = factory();
        let ordinary_pm = ProbeManager::new(Some("agent"));
        let ordinary = factory.build(ordinary_pm.clone());
        let launch_pm = Arc::new(FakeProcessManager::new());
        // Construct before probing too: related registries observe later selection.
        let launch = factory.build(launch_pm.clone());
        assert_eq!(launch.kinds(), REGISTRATION_ORDER.to_vec());
        assert!(ordinary.require("cursor").unwrap().test().await.ok);
        assert_eq!(
            *ordinary_pm.probes.lock().unwrap(),
            ["cursor-agent", "agent"]
        );
        let before = ordinary_pm.fake.calls.len();
        execute(
            launch.require("cursor").unwrap().as_ref(),
            &launch_pm,
            "agent",
        )
        .await;
        assert_eq!(
            ordinary_pm.fake.calls.len(),
            before,
            "launch must not use ordinary manager"
        );
    }

    #[tokio::test]
    async fn fresh_factory_launch_defaults_to_cursor_agent_without_probe() {
        let pm = Arc::new(FakeProcessManager::new());
        let registry = factory().build(pm.clone());
        execute(
            registry.require("cursor").unwrap().as_ref(),
            &pm,
            "cursor-agent",
        )
        .await;
    }

    #[tokio::test]
    async fn failed_probe_retains_previous_family_selection() {
        let factory = factory();
        let pm = ProbeManager::new(Some("agent"));
        let registry = factory.build(pm.clone());
        assert!(registry.require("cursor").unwrap().test().await.ok);
        *pm.available.lock().unwrap() = None;
        assert!(!registry.require("cursor").unwrap().test().await.ok);
        let launch_pm = Arc::new(FakeProcessManager::new());
        let launch = factory.build(launch_pm.clone());
        execute(
            launch.require("cursor").unwrap().as_ref(),
            &launch_pm,
            "agent",
        )
        .await;
    }

    #[tokio::test]
    async fn failed_first_probe_keeps_default_and_successful_reprobe_can_prefer_cursor_agent() {
        let factory = factory();
        let pm = ProbeManager::new(None);
        let registry = factory.build(pm.clone());
        let cursor = registry.require("cursor").unwrap();
        assert!(!cursor.test().await.ok);
        let default_pm = Arc::new(FakeProcessManager::new());
        let default = factory.build(default_pm.clone());
        execute(
            default.require("cursor").unwrap().as_ref(),
            &default_pm,
            "cursor-agent",
        )
        .await;
        *pm.available.lock().unwrap() = Some("agent");
        assert!(cursor.test().await.ok);
        *pm.available.lock().unwrap() = Some("cursor-agent");
        assert!(cursor.test().await.ok);
        let preferred_pm = Arc::new(FakeProcessManager::new());
        let preferred = factory.build(preferred_pm.clone());
        drop(factory);
        execute(
            preferred.require("cursor").unwrap().as_ref(),
            &preferred_pm,
            "cursor-agent",
        )
        .await;
    }

    #[tokio::test]
    async fn related_registries_retain_clock_and_claude_prompt_directory() {
        let root = tempfile::tempdir().unwrap();
        // Claude creates the supplied private child with mode 0700; the
        // ambient umask need not make a generic tempfile directory private.
        let directory = root.path().join("prompts");
        let factory = AdapterRegistryFactory::new(
            Arc::new(FixedClock::new()),
            crate::process::gate::SpawnDomain::for_synthetic_processes(),
            Some(directory.clone()),
        );
        for _ in 0..2 {
            let pm = Arc::new(FakeProcessManager::new().with_stdout("hello\n"));
            let registry = factory.build(pm.clone());
            assert_eq!(registry.kinds(), REGISTRATION_ORDER.to_vec());
            let params = || ExecuteParams {
                prompt: "user prompt".to_owned(),
                system_prompt: Some("private system prompt".to_owned()),
                workspace: PathBuf::from("/synthetic-workspace"),
                env: Default::default(),
                inherit_env: Default::default(),
                config: orch_domain::AgentConfig {
                    command: Some("echo synthetic".to_owned()),
                    ..Default::default()
                },
                cancel: tokio_util::sync::CancellationToken::new(),
            };
            let handle = registry
                .require("claude")
                .unwrap()
                .execute(params())
                .unwrap();
            let calls = pm.calls.calls();
            let Some(FakeProcessManagerCall::Spawn { args, .. }) = calls.first() else {
                panic!("missing synthetic Claude spawn");
            };
            let index = args
                .iter()
                .position(|arg| arg == "--system-prompt-file")
                .unwrap();
            let path = PathBuf::from(&args[index + 1]);
            assert_eq!(path.parent(), Some(directory.as_path()));
            assert_eq!(
                std::fs::read_to_string(&path).unwrap(),
                "private system prompt"
            );
            let _: Vec<_> = handle.events.collect().await;
            assert!(!path.exists());
            let handle = registry
                .require("shell")
                .unwrap()
                .execute(params())
                .unwrap();
            let events: Vec<_> = handle.events.collect().await;
            assert!(!events.is_empty());
            for event in events {
                assert_eq!(
                    event.unwrap().timestamp,
                    orch_core::test_support::FIXED_NOW_ISO
                );
            }
        }
    }

    #[tokio::test]
    async fn independent_factories_and_standalone_constructors_start_fresh() {
        let selected = factory();
        let registry = selected.build(ProbeManager::new(Some("agent")));
        assert!(registry.require("cursor").unwrap().test().await.ok);
        let other_pm = Arc::new(FakeProcessManager::new());
        let other = factory().build(other_pm.clone());
        execute(
            other.require("cursor").unwrap().as_ref(),
            &other_pm,
            "cursor-agent",
        )
        .await;
        let standalone_pm = Arc::new(FakeProcessManager::new());
        let standalone = CursorAdapter::new(standalone_pm.clone());
        execute(&standalone, &standalone_pm, "cursor-agent").await;
        let registry_pm = Arc::new(FakeProcessManager::new());
        let standalone_registry = build_registry(registry_pm.clone());
        execute(
            standalone_registry.require("cursor").unwrap().as_ref(),
            &registry_pm,
            "cursor-agent",
        )
        .await;
        let selected_pm = Arc::new(FakeProcessManager::new());
        let still_selected = selected.build(selected_pm.clone());
        execute(
            still_selected.require("cursor").unwrap().as_ref(),
            &selected_pm,
            "agent",
        )
        .await;
    }
}
