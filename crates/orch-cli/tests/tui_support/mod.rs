//! A test daemon for the in-process dashboard tests (S2c).
//!
//! Every dashboard test talks to a real daemon front end the way `orch tui`
//! does: an in-process [`DaemonHarness`] bound to a short private Unix socket,
//! reached through the production [`Connector::from_config`] dial path
//! (socket validation, peer credentials, handshake). The project is pointed,
//! so the daemon is the SQLite one: changes are seeded through a client and
//! peeks read storage through the harness's test access, **never as the thing
//! under test**. Nothing here starts an `orch` process, and nothing
//! reaches `~/.orchestry` or a real project's daemon: the project is a fresh
//! temp dir, `global.yml` lives inside it, and the client refuses any socket
//! outside the harness's own directory.
#![allow(dead_code, reason = "each test crate uses a subset of this module")]

pub(crate) use crate::switch_fixture;

#[path = "../common/native.rs"]
#[allow(
    clippy::duplicate_mod,
    reason = "tui_daemon also reaches this file through push_support"
)]
mod native;

use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;

use orch_cli::tui::{Connector, DaemonBackend};
use orch_client::ClientConfig;
use orch_client::lane::Connection;
use orch_core::store::events::SequencedEvent;
use orch_core::store::leases::{ClaimOutcome, NewLease};
use orch_core::store::{Entity, Filter, PageRequest, ReadSnapshot, Record, StoreError, UnitOfWork};
use orch_daemon::testing::{DaemonHarness, HarnessBuilder, ProjectAccess};
use orch_domain::{Agent, AgentStatus, Goal, Message, Run, RunEvent, Task, TaskStatus, Team};
use orch_engine::FullEngine;
use orch_infra::storage::FileGlobalConfigStore;
use orch_proto::error::ErrorBody;
use orch_proto::handshake::{Caller, CallerKind, SessionMode};
use orch_proto::ops::Op;

/// Use the same offline init path as the binary-level dashboard fixtures.
pub fn init_project(root: &Path) {
    native::init(root, &root.join(".test-home"), "tui-fixture");
}

/// A running test daemon over one project.
pub struct TestDaemon {
    harness: DaemonHarness,
    config: ClientConfig,
    // Keep diagnostic executables and their home alive until after the harness.
    _diagnostics: tempfile::TempDir,
}

impl TestDaemon {
    /// Start a daemon over `root` (already initialised) with `builder`'s seams
    /// plus a bound socket and `global.yml` kept inside the project.
    pub async fn start(root: &Path, builder: HarnessBuilder) -> TestDaemon {
        switch_fixture::require_hosted_ci();
        // A dashboard's first tick requests models.catalog. Its daemon must
        // resolve those probes against test-owned programs, never the caller's
        // PATH, HOME or CODEX_HOME. Replace the complete child environment;
        // /usr/bin:/bin is fixed for shell-agent fixtures, not inherited.
        let diagnostics = tempfile::tempdir().expect("diagnostic sandbox");
        let bin = diagnostics.path().join("bin");
        let home = root.join(".test-home");
        std::fs::create_dir_all(&bin).expect("diagnostic executables");
        native::private_dir(&home);
        for name in [
            "claude",
            "codex",
            "cursor",
            "cursor-agent",
            "agent",
            "opencode",
            "pi",
            "grok",
            "agy",
        ] {
            use std::os::unix::fs::PermissionsExt;
            let path = bin.join(name);
            std::fs::write(&path, "#!/bin/sh\nexit 127\n").expect("test-owned adapter");
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o700))
                .expect("executable adapter");
        }
        let path = std::env::join_paths([bin.as_path(), Path::new("/usr/bin"), Path::new("/bin")])
            .expect("diagnostic PATH");
        let harness = builder
            .environment([
                ("PATH".into(), path),
                ("HOME".into(), home.clone().into_os_string()),
                ("CODEX_HOME".into(), home.join(".codex").into_os_string()),
                (
                    "ORCH_DATA_HOME".into(),
                    switch_fixture::data_home(root).into_os_string(),
                ),
            ])
            .global_config_path(root.join(".orchestry/global.yml"))
            .on_socket()
            .start_in(root)
            .await
            .unwrap_or_else(|error| panic!("{}", start_failure(&error)));
        let config = client_config(&harness);
        TestDaemon {
            harness,
            config,
            _diagnostics: diagnostics,
        }
    }

    /// The daemon's dispatch is OFF by default (design D8), as on a real
    /// explicit start.
    pub async fn start_default(root: &Path) -> TestDaemon {
        Self::start(root, DaemonHarness::builder().maintenance_timer(false)).await
    }

    pub fn harness(&self) -> &DaemonHarness {
        &self.harness
    }

    /// For what has no SQLite equivalent. It panics on a pointed project, so
    /// a case that still needs it stays red and names the reason.
    pub fn file_engine(&self) -> &FullEngine {
        self.harness.engine()
    }

    /// The test's own view of the `global.yml` the daemon was given.
    pub fn global_config(&self) -> FileGlobalConfigStore {
        FileGlobalConfigStore::at(self.root().join(".orchestry/global.yml"))
    }

    // ── seeding through a client ─────────────────────────────────────────

    /// A second client on the project's protocol.
    pub async fn client(&self) -> Connection {
        Connection::connect(&self.config)
            .await
            .expect("seeding client")
    }

    /// One typed operation, its arguments written as JSON.
    async fn send<A>(&self, args: serde_json::Value) -> A::Output
    where
        A: Op + serde::de::DeserializeOwned,
    {
        let args: A = serde_json::from_value(args).expect("operation arguments");
        self.client()
            .await
            .request(args)
            .await
            .expect("seeding request")
    }

    /// Set project settings. SQLite storage never reads `config.yml`.
    pub async fn configure(&self, settings: &[(&str, &str)]) {
        for (key, value) in settings {
            self.send::<orch_proto::ops::args::ConfigSetArgs>(
                serde_json::json!({"key": key, "value": value}),
            )
            .await;
        }
    }

    pub async fn config_value(&self, key: &str) -> Option<serde_json::Value> {
        self.send::<orch_proto::ops::args::ConfigGetArgs>(serde_json::json!({"key": key}))
            .await
            .value
    }

    pub async fn create_task(&self, title: &str) -> Task {
        self.send::<orch_proto::ops::args::TaskCreateArgs>(serde_json::json!({"title": title}))
            .await
    }

    pub async fn assign_task(&self, id: &str, agent: &str) {
        self.send::<orch_proto::ops::args::TaskAssignArgs>(
            serde_json::json!({"id": id, "agent_id": agent}),
        )
        .await;
    }

    pub async fn cancel_task(&self, id: &str) {
        self.send::<orch_proto::ops::args::TaskCancelArgs>(serde_json::json!({"id": id}))
            .await;
    }

    /// A `shell` agent that never execs anything real.
    pub async fn create_shell_agent(&self, name: &str) -> Agent {
        self.create_agent_with(name, "shell", Some("true")).await
    }

    pub async fn create_agent_with(
        &self,
        name: &str,
        adapter: &str,
        command: Option<&str>,
    ) -> Agent {
        self.send::<orch_proto::ops::args::AgentCreateArgs>(
            serde_json::json!({"name": name, "adapter": adapter, "command": command}),
        )
        .await
        .agent
    }

    pub async fn disable_agent(&self, id: &str) {
        self.send::<orch_proto::ops::args::AgentDisableArgs>(serde_json::json!({"id": id}))
            .await;
    }

    pub async fn remove_agent(&self, id: &str) {
        self.send::<orch_proto::ops::args::AgentRemoveArgs>(serde_json::json!({"id": id}))
            .await;
    }

    pub async fn create_goal(&self, title: &str) -> Goal {
        self.send::<orch_proto::ops::args::GoalCreateArgs>(serde_json::json!({"title": title}))
            .await
    }

    pub async fn set_goal_status(&self, id: &str, status: orch_domain::GoalStatus) {
        self.send::<orch_proto::ops::args::GoalStatusArgs>(
            serde_json::json!({"id": id, "status": status, "force": false}),
        )
        .await;
    }

    // ── peeks and rows no operation makes ────────────────────────────────

    pub fn access(&self) -> ProjectAccess<'_> {
        self.harness.access().expect("a SQLite test daemon")
    }

    async fn entities(&self, filter: Filter) -> Vec<Entity> {
        self.access()
            .read(move |snapshot: &dyn ReadSnapshot| {
                Box::pin(async move {
                    let mut page = PageRequest {
                        limit: 1_000,
                        ..PageRequest::default()
                    };
                    let mut entities = Vec::new();
                    loop {
                        let got = snapshot.list(&filter, &page).await?;
                        entities.extend(got.items.into_iter().map(|row: Record| row.entity));
                        match got.next_cursor {
                            Some(cursor) => page.cursor = Some(cursor),
                            None => return Ok::<_, StoreError>(entities),
                        }
                    }
                })
            })
            .await
            .expect("snapshot")
            .expect("list")
    }

    pub async fn tasks(&self) -> Vec<Task> {
        let filter = Filter::Tasks {
            status: None,
            goal: None,
        };
        self.entities(filter)
            .await
            .into_iter()
            .filter_map(|entity| match entity {
                Entity::Task(task) => Some(*task),
                _ => None,
            })
            .collect()
    }

    pub async fn task(&self, id: &str) -> Task {
        self.tasks()
            .await
            .into_iter()
            .find(|task| task.id == id)
            .expect("the task is stored")
    }

    pub async fn runs(&self, task: &str) -> Vec<Run> {
        let filter = Filter::Runs {
            task: Some(task.to_owned()),
            agent: None,
            finished_since: None,
        };
        self.entities(filter)
            .await
            .into_iter()
            .filter_map(|entity| match entity {
                Entity::Run(run) => Some(*run),
                _ => None,
            })
            .collect()
    }

    pub async fn agents(&self) -> Vec<Agent> {
        self.entities(Filter::Agents)
            .await
            .into_iter()
            .filter_map(|entity| match entity {
                Entity::Agent(agent) => Some(*agent),
                _ => None,
            })
            .collect()
    }

    pub async fn agent(&self, id: &str) -> Agent {
        self.agents()
            .await
            .into_iter()
            .find(|agent| agent.id == id)
            .expect("the agent is stored")
    }

    pub async fn goals(&self) -> Vec<Goal> {
        self.entities(Filter::Goals { status: None })
            .await
            .into_iter()
            .filter_map(|entity| match entity {
                Entity::Goal(goal) => Some(*goal),
                _ => None,
            })
            .collect()
    }

    pub async fn teams(&self) -> Vec<Team> {
        self.entities(Filter::Teams)
            .await
            .into_iter()
            .filter_map(|entity| match entity {
                Entity::Team(team) => Some(*team),
                _ => None,
            })
            .collect()
    }

    pub async fn messages(&self) -> Vec<Message> {
        let filter = Filter::Messages {
            recipient: None,
            participant: None,
        };
        self.entities(filter)
            .await
            .into_iter()
            .filter_map(|entity| match entity {
                Entity::Message(message) => Some(*message),
                _ => None,
            })
            .collect()
    }

    pub async fn pending_messages(&self, agent: &str) -> Vec<Message> {
        self.messages()
            .await
            .into_iter()
            .filter(|message| {
                message.to_agent_id.as_deref() == Some(agent)
                    && message.status == orch_domain::MessageStatus::Pending
            })
            .collect()
    }

    async fn write<F>(&self, what: &str, work: F)
    where
        F: FnOnce(&mut dyn UnitOfWork) -> orch_core::store::Result<()> + Send + 'static,
    {
        self.access()
            .write(work)
            .await
            .unwrap_or_else(|error| panic!("{what}: {error}"));
    }

    /// Move a task straight to `status`, as no single operation does.
    pub async fn set_task_status(&self, id: &str, status: TaskStatus) {
        let mut task = self.task(id).await;
        task.status = status;
        self.put("set the task status", Entity::Task(Box::new(task)))
            .await;
    }

    pub async fn set_agent_status(&self, id: &str, status: AgentStatus) {
        let mut agent = self.agent(id).await;
        agent.status = status;
        self.put("set the agent status", Entity::Agent(Box::new(agent)))
            .await;
    }

    /// Create the row, or replace it at its current revision.
    pub async fn put(&self, what: &str, entity: Entity) {
        self.write(what, move |unit| {
            match unit.get(entity.kind(), entity.id())? {
                Some(row) => unit.update(entity, row.revision)?,
                None => unit.create(entity)?,
            };
            Ok(())
        })
        .await;
    }

    /// Store a run. A task's runs need different attempt numbers, so it takes
    /// the next one.
    pub async fn save_run(&self, mut run: Run) {
        self.write("save the run", move |unit| {
            let filter = Filter::Runs {
                task: Some(run.task_id.clone()),
                agent: None,
                finished_since: None,
            };
            let page = PageRequest {
                limit: 1_000,
                ..PageRequest::default()
            };
            let earlier = unit.list(&filter, &page)?.items.len();
            run.attempt = u32::try_from(earlier).expect("few runs") + 1;
            unit.create(Entity::Run(Box::new(run)))?;
            Ok(())
        })
        .await;
    }

    /// Give a stored run its one event. Events are appended under a lease, so
    /// this takes one for the append and releases it in the same transaction.
    pub async fn append_event(&self, run: &Run, event: RunEvent) {
        let claim = NewLease {
            task: run.task_id.clone(),
            agent: run.agent_id.clone(),
            run: run.id.clone(),
        };
        self.write("append the event", move |unit| {
            let ClaimOutcome::Granted(lease) = unit.claim_lease(&claim, 0)? else {
                return Err(StoreError::StaleEpoch);
            };
            let batch = [SequencedEvent { seq: 1, event }];
            unit.append_events(&claim.run, &lease.lineage, lease.epoch, &batch)?;
            unit.release_lease(&claim.task, &lease.lineage, lease.epoch)?;
            Ok(())
        })
        .await;
    }

    pub fn root(&self) -> &Path {
        self.harness.project_root()
    }

    /// The production connector for this daemon's socket.
    pub fn connector(&self) -> Connector {
        Connector::from_config(self.config.clone(), CallerKind::Tui)
    }

    /// The connector `orch web`'s preflight uses for this daemon.
    pub fn web_connector(&self) -> Connector {
        Connector::from_config(self.config.clone(), CallerKind::Web)
    }

    /// The client config a frontend would build for this project.
    pub fn client_config(&self) -> ClientConfig {
        self.config.clone()
    }

    /// Stop the daemon the clean way (what `orch daemon stop` does).
    pub async fn shutdown(self) {
        self.harness.shutdown().await.expect("stop the test daemon");
    }

    /// Stop the daemon and keep its test access, which is then refused.
    pub async fn stop_in_place(&mut self) {
        self.harness
            .stop_in_place()
            .await
            .expect("stop the test daemon");
    }

    /// Launch a dashboard backend against this daemon.
    pub async fn launch(&self) -> DaemonBackend {
        DaemonBackend::launch(
            self.connector(),
            "9.9.9",
            self.root().to_path_buf(),
            Arc::new(AtomicBool::new(false)),
        )
        .await
        .expect("launch the dashboard backend")
    }
}

fn start_failure(error: &orch_daemon::DaemonError) -> String {
    let code = ErrorBody::from(error).code;
    // The foreground CLI's lifecycle_result prints DaemonError's Display
    // with a decorative prefix and escaped controls. Use the same source
    // here, before escaping, without capturing process-global stderr.
    let line = first_error_line(&error.to_string());
    let line = line.as_deref().unwrap_or("unavailable");
    format!(
        "could not start the test daemon (exit status: unavailable, error CODE: {code:?}, first error: {line})"
    )
}

fn first_error_line(text: &str) -> Option<String> {
    let line = text
        .split(['\n', '\r', '\u{85}', '\u{2028}', '\u{2029}'])
        .next()?;
    let clean: String = line.chars().filter(|c| !c.is_control()).collect();
    let clean = clean.trim();
    if clean.is_empty() || clean.starts_with(['{', '[']) {
        return None;
    }
    // Match the subprocess harness: a displayed Unix path can contain
    // spaces and punctuation with no reliable end delimiter.
    let redacted = clean
        .split_once('/')
        .map_or_else(|| clean.to_owned(), |(prefix, _)| format!("{prefix}<path>"));
    Some(redacted.chars().take(160).collect())
}

/// The client config for `harness`: explicit socket, refused outside its own
/// directory, caller = the dashboard, owner (no agent) context.
pub fn client_config(harness: &DaemonHarness) -> ClientConfig {
    let socket = harness.socket().expect("bound socket").to_path_buf();
    let root = harness.project_root().to_path_buf();
    ClientConfig {
        cwd: root.clone(),
        project_root: Some(root),
        test_socket_root: socket.parent().map(Path::to_path_buf),
        socket: Some(socket),
        caller: Caller {
            kind: CallerKind::Tui,
            agent_id: None,
            pid: None,
        },
        mode: SessionMode::Normal,
        agent_context: false,
    }
}

/// A connector for a project that has **no** daemon: the real dial path
/// against a socket path nothing listens on.
pub fn absent_daemon_connector(root: &Path, scratch: &Path) -> Connector {
    absent_daemon_connector_as(root, scratch, CallerKind::Tui)
}

/// [`absent_daemon_connector`] as `orch web`'s preflight opens it.
pub fn absent_daemon_web_connector(root: &Path, scratch: &Path) -> Connector {
    absent_daemon_connector_as(root, scratch, CallerKind::Web)
}

fn absent_daemon_connector_as(root: &Path, scratch: &Path, kind: CallerKind) -> Connector {
    Connector::from_config(
        ClientConfig {
            cwd: root.to_path_buf(),
            project_root: Some(root.to_path_buf()),
            test_socket_root: Some(scratch.to_path_buf()),
            socket: Some(scratch.join("s")),
            caller: Caller {
                kind,
                agent_id: None,
                pid: None,
            },
            mode: SessionMode::Normal,
            agent_context: false,
        },
        kind,
    )
}

/// A short private scratch directory under `/tmp` (a socket path budget of
/// 104 bytes on macOS rules out `$TMPDIR`).
pub fn short_scratch() -> tempfile::TempDir {
    use std::os::unix::fs::PermissionsExt;
    tempfile::Builder::new()
        .prefix("otu-")
        .permissions(std::fs::Permissions::from_mode(0o700))
        .tempdir_in("/tmp")
        .expect("scratch dir")
}

/// Run `body` on a thread that is not driving the runtime, as the draw loop
/// is, and hand back whatever it returns.
pub async fn on_draw_thread<T, F>(mut backend: DaemonBackend, body: F) -> (DaemonBackend, T)
where
    T: Send + 'static,
    F: FnOnce(&mut DaemonBackend) -> T + Send + 'static,
{
    tokio::task::spawn_blocking(move || {
        let value = std::thread::scope(|scope| {
            scope
                .spawn(|| body(&mut backend))
                .join()
                .expect("the draw thread panicked")
        });
        (backend, value)
    })
    .await
    .expect("the blocking task panicked")
}

#[cfg(test)]
mod startup_error_tests {
    use super::*;

    #[test]
    fn startup_panic_line_reports_the_typed_code_and_first_display_line() {
        let error = orch_daemon::DaemonError::InvalidArguments("private path\nextra line".into());
        assert_eq!(
            start_failure(&error),
            "could not start the test daemon (exit status: unavailable, error CODE: InvalidArguments, first error: private path)"
        );
    }
    fn invalid_arguments_panic(detail: &str) -> String {
        start_failure(&orch_daemon::DaemonError::InvalidArguments(detail.into()))
    }

    #[test]
    fn startup_panic_line_removes_controls_from_display() {
        assert!(
            invalid_arguments_panic("da\t ta\u{001b}\u{007f}").ends_with("first error: da ta)")
        );
    }

    #[test]
    fn startup_panic_line_redacts_a_path_with_spaces() {
        assert!(
            invalid_arguments_panic("cannot open /invented/path with spaces/data.db: missing")
                .ends_with("first error: cannot open <path>)")
        );
    }

    #[test]
    fn startup_panic_line_truncates_unicode_after_path_redaction() {
        let prefix = "界".repeat(157);
        let panic = invalid_arguments_panic(&format!("{prefix}/invented/path with spaces"));
        assert!(panic.ends_with(&format!("first error: {prefix}<pa)")));
    }

    #[test]
    fn startup_panic_line_marks_an_absent_display_line_unavailable() {
        assert!(invalid_arguments_panic("\nsecond").ends_with("first error: unavailable)"));
    }

    #[test]
    fn startup_panic_line_does_not_print_a_malformed_record() {
        assert!(
            invalid_arguments_panic(r#"{"message":"private""#)
                .ends_with("first error: unavailable)")
        );
    }

    #[test]
    fn startup_panic_line_uses_plain_display_text() {
        assert_eq!(
            start_failure(&orch_daemon::DaemonError::NotInitialized),
            "could not start the test daemon (exit status: unavailable, error CODE: NotInitialized, first error: Not initialized)"
        );
    }
}
