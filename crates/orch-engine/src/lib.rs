//! Services, the orchestrator, the event bus and the container.
//!
//! The engine is the application layer: it owns every behaviour that is not
//! persistence, process management or presentation. Each service depends only on
//! `orch-core` port traits, which is what lets the whole layer be unit-tested
//! against in-memory fakes.

//! The legacy unit-test scheduler is excluded from normal library builds.
//! Shipped owners use the daemon API instead.
//!
//! ```compile_fail,E0599
//! use orch_engine::Orchestrator;
//! let _ = Orchestrator::run_task;
//! ```
//!
//! ```compile_fail,E0599
//! use orch_engine::Orchestrator;
//! let _ = Orchestrator::run_all;
//! ```
//!
//! ```compile_fail,E0599
//! use orch_engine::Orchestrator;
//! let _ = Orchestrator::start_watch;
//! ```
//!
//! ```compile_fail,E0599
//! use orch_engine::Orchestrator;
//! let _ = Orchestrator::start_watch_with::<fn() -> std::future::Ready<orch_core::error::Result<()>>, std::future::Ready<orch_core::error::Result<()>>>;
//! ```
//!
//! ```compile_fail,E0599
//! use orch_engine::Orchestrator;
//! let _ = Orchestrator::stop;
//! ```
//!
//! ```compile_fail,E0599
//! use orch_engine::Orchestrator;
//! let _ = Orchestrator::wait_for_stop;
//! ```
//!
//! ```compile_fail,E0599
//! use orch_engine::Orchestrator;
//! let _ = Orchestrator::handle_signal;
//! ```
//!
//! ```compile_fail,E0599
//! use orch_engine::Orchestrator;
//! let _ = Orchestrator::interrupt;
//! ```
//!
//! ```compile_fail,E0599
//! use orch_engine::Orchestrator;
//! let _ = Orchestrator::is_interrupted;
//! ```
//!
//! ```compile_fail,E0599
//! use orch_engine::Orchestrator;
//! let _ = Orchestrator::stop_interrupted_runs;
//! ```
//!
//! ```compile_fail,E0432
//! use orch_engine::WatchOptions;
//! ```
//!
//! ```compile_fail,E0432
//! use orch_engine::orchestrator::WatchOptions;
//! ```
//!
//! Method-item and import controls use the same library and example forms:
//!
//! ```
//! use orch_engine::Orchestrator;
//! let _ = Orchestrator::daemon_tick;
//! ```
//!
//! ```
//! use orch_engine::Orchestrator;
//! let _ = Orchestrator::daemon_launch_task;
//! ```
//!
//! ```
//! use orch_engine::Orchestrator;
//! let _ = Orchestrator::daemon_stop;
//! ```
//!
//! ```
//! use orch_engine::Orchestrator;
//! let _ = Orchestrator::wait_for_collectors;
//! ```
//!
//! ```
//! use orch_engine::OrchestratorDeps;
//! ```

// Stricter than the workspace lints, for library code only (integration tests are separate crates and
// `clippy.toml` allows unwrap and print inside `#[cfg(test)]`). See AGENTS.md, "Rust coding standards".
#![deny(
    unreachable_pub,
    clippy::unwrap_used,
    clippy::print_stdout,
    clippy::print_stderr
)]

pub mod agent_factory;
pub mod agent_service;
pub mod attention;
pub mod attention_page;
pub mod container;
pub mod db_status;
pub mod disk_floor;
pub mod doctor_service;
pub mod events;
pub mod goal_service;
pub mod joined_controls;
pub mod lock;
pub mod maintenance;
pub mod message_service;
pub mod orchestrator;
pub mod org_templates;
pub mod peer_facade;
pub mod prompt_mode;
pub mod review_runner;
pub mod run_cap;
pub mod run_events;
pub mod run_service;
pub mod scheduler;
pub mod task_service;
pub mod team_service;

pub use agent_factory::{is_mcp_skill, template_to_agent_input};
pub use agent_service::{AgentService, AgentStatsUpdate, UpdateAgentFields};
#[cfg(target_os = "linux")]
pub use container::{
    CancelTask, NativeCompletion, NativeDispatch, NativeDispatchError, NativeJob, NativePeerOwner,
    NativeReadError, NativeRemoteDispatch, NativeRemoteError, NativeRemoteOutcome, NativeRuntime,
    NativeShutdown, NativeStop, NativeStopError, SnapshotWork, StopPart, StopReporter,
    TaskCancelled, with_attachment_key,
};
pub use container::{
    ContextService, Engine, EngineSeams, FullEngine, build_full, build_full_with,
    build_full_with_peer, build_full_with_processes, build_light, build_light_with,
};
pub use doctor_service::{CheckStatus, DoctorCheck, DoctorReport, DoctorService};
pub use events::{EventBus, EventHandler, EventSubscription, Unsubscribe};
pub use goal_service::{GoalService, UpdateGoalFields};
pub use lock::{FileLock, InMemoryLock, LockResult, ProjectLock};
pub use message_service::MessageService;
#[cfg(test)]
pub use orchestrator::WatchOptions;
pub use orchestrator::{Orchestrator, OrchestratorDeps};
pub use review_runner::{
    CommandOutcome, CommandRunner, ProcessCommandRunner, ReviewRunner, ReviewRunnerOptions,
    all_passed, format_report,
};
pub use run_service::{CreateRunInput, RetryContext, RunService};
pub use task_service::{TaskService, UpdateTaskFields};
pub use team_service::TeamService;
