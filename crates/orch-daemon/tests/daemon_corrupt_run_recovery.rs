#![cfg(feature = "testing")]
//! Regressions for #657, using only an isolated file-backed daemon and fake agents.

mod support;

use orch_daemon::testing::DaemonHarness;
use serde_json::json;
use support::{Raw, ok, quick_agent, task, task_status};

const EVENTS: &[u8] = b"{\"type\":\"private-synthetic-evidence\"}\n";

fn corrupt_history(daemon: &DaemonHarness) -> std::path::PathBuf {
    let runs = daemon.project_root().join(".orchestry/runs");
    std::fs::create_dir_all(&runs).unwrap();
    std::fs::write(runs.join("run_broken.json"), b"").unwrap();
    std::fs::write(runs.join("run_broken.jsonl"), EVENTS).unwrap();
    runs
}

fn preserved(runs: &std::path::Path) {
    assert_eq!(std::fs::read(runs.join("run_broken.json")).unwrap(), b"");
    assert_eq!(
        std::fs::read(runs.join("run_broken.jsonl")).unwrap(),
        EVENTS
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn unrelated_corruption_does_not_prevent_explicit_dispatch() {
    let daemon = DaemonHarness::builder()
        .maintenance_timer(false)
        .on_socket()
        .start()
        .await
        .unwrap();
    let mut raw = Raw::session(&daemon, "cli", "normal").await;
    let agent = quick_agent(&mut raw, &daemon, "independent", 0).await;
    let agent2 = quick_agent(&mut raw, &daemon, "second", 0).await;
    let id = task(
        &mut raw,
        "independent work",
        json!({"assignee": agent, "scope": ["one/**"]}),
    )
    .await;
    let id2 = task(
        &mut raw,
        "second work",
        json!({"assignee": agent2, "scope": ["two/**"]}),
    )
    .await;
    let runs = corrupt_history(&daemon);
    let reply = raw
        .request(1, "dispatch.run_task", json!({"task_id": id}))
        .await;
    preserved(&runs);
    ok(&reply);
    assert_eq!(task_status(&mut raw, &id).await, "review");
    ok(&raw
        .request(2, "dispatch.run_task", json!({"task_id": id2}))
        .await);
    assert_eq!(task_status(&mut raw, &id2).await, "review");
    assert!(daemon.engine().run_service.get("run_broken").await.is_err());
    assert!(daemon.engine().run_service.list_all().await.is_err());
    let _project = daemon.quiesce().await.unwrap();
    preserved(&runs);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn queued_cancel_response_agrees_with_persisted_state_despite_corrupt_history() {
    let daemon = DaemonHarness::builder()
        .maintenance_timer(false)
        .on_socket()
        .start()
        .await
        .unwrap();
    let mut raw = Raw::session(&daemon, "cli", "normal").await;
    let id = task(&mut raw, "queued cancellation", json!({})).await;
    let runs = corrupt_history(&daemon);
    let reply = raw.request(1, "task.cancel", json!({"id": id})).await;
    let persisted = task_status(&mut raw, &id).await;
    assert_eq!(persisted, "cancelled", "{reply}");
    preserved(&runs);
    assert_eq!(ok(&reply)["status"], persisted);
    let _project = daemon.quiesce().await.unwrap();
    preserved(&runs);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn restart_preserves_unrelated_corrupt_history_and_becomes_ready() {
    let daemon = DaemonHarness::builder()
        .maintenance_timer(false)
        .on_socket()
        .start()
        .await
        .unwrap();
    let runs = corrupt_history(&daemon);
    let project = daemon.quiesce().await.unwrap();
    preserved(&runs);
    let restarted = DaemonHarness::builder()
        .maintenance_timer(false)
        .on_socket()
        .start_in(project.project_root())
        .await
        .unwrap();
    preserved(&runs);
    let mut raw = Raw::session(&restarted, "cli", "normal").await;
    for (op, args) in [
        ("run.get", json!({"id": "run_broken"})),
        ("run.list", json!({})),
        ("run.history", json!({})),
    ] {
        let reply = raw.request(20, op, args).await;
        assert!(
            reply["err"]["message"]
                .as_str()
                .unwrap()
                .contains("run_broken.json"),
            "{reply}"
        );
    }
    restarted.shutdown().await.unwrap();
    preserved(&runs);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cancellation_preflights_io_and_reports_post_commit_failure() {
    let daemon = DaemonHarness::builder()
        .maintenance_timer(false)
        .on_socket()
        .start()
        .await
        .unwrap();
    let mut raw = Raw::session(&daemon, "cli", "normal").await;
    let id = task(&mut raw, "queued", json!({})).await;
    let runs = daemon.project_root().join(".orchestry/runs");
    std::fs::create_dir_all(&runs).unwrap();
    let broken = runs.join("io.json");
    std::fs::create_dir(&broken).unwrap();
    let error = raw.request(3, "task.cancel", json!({"id": id})).await;
    assert!(
        error["err"]["message"].as_str().unwrap().contains("read"),
        "{error}"
    );
    assert_eq!(task_status(&mut raw, &id).await, "todo");
    std::fs::remove_dir(&broken).unwrap();

    let state = daemon.project_root().join(".orchestry/tasks/_index.json");
    let original = std::fs::read(&state).unwrap();
    std::fs::remove_file(&state).unwrap();
    std::fs::create_dir(&state).unwrap();
    let error = raw.request(4, "task.cancel", json!({"id": id})).await;
    assert_eq!(task_status(&mut raw, &id).await, "cancelled");
    assert!(
        error["err"]["message"]
            .as_str()
            .unwrap()
            .contains("persisted task status is cancelled"),
        "{error}"
    );
    std::fs::remove_dir(&state).unwrap();
    std::fs::write(&state, original).unwrap();
    daemon.shutdown().await.unwrap();
}

#[derive(Default)]
struct ReservedProcesses {
    dead: std::sync::Mutex<Vec<u32>>,
    signals: std::sync::atomic::AtomicUsize,
}

#[async_trait::async_trait]
impl orch_core::ProcessManager for ReservedProcesses {
    fn is_alive(&self, pid: u32) -> bool {
        !self.dead.lock().unwrap().contains(&pid)
    }
    fn kill(&self, _: u32, _: orch_core::Signal) {
        self.signals
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    }
    async fn kill_with_grace(&self, pid: u32, _: std::time::Duration) {
        self.kill(pid, orch_core::Signal::Term);
    }
    fn spawn(
        &self,
        _: &str,
        _: &[String],
        _: orch_core::process::SpawnOptions,
    ) -> orch_core::Result<orch_core::process::SpawnedChild> {
        Err(orch_core::Error::other(
            "reservation recovery must not spawn",
        ))
    }
}

async fn seeded_reservation(pid: u32) -> (orch_daemon::testing::QuiescedProject, String, String) {
    let daemon = DaemonHarness::builder()
        .maintenance_timer(false)
        .start()
        .await
        .unwrap();
    let mut raw = Raw::session(&daemon, "cli", "normal").await;
    let agent = quick_agent(&mut raw, &daemon, "reserved", 0).await;
    let id = task(&mut raw, "interrupted run", json!({"assignee": agent})).await;
    let mut task = daemon.engine().tasks.get(&id).await.unwrap().unwrap();
    task.status = orch_domain::TaskStatus::Retrying;
    task.attempts = 1;
    task.feedback = Some("earlier feedback".into());
    daemon.engine().tasks.save(&task).await.unwrap();
    drop(raw);
    let project = daemon.quiesce().await.unwrap();
    let root = project.project_root().join(".orchestry");
    let mut state: orch_domain::OrchestratorState =
        serde_json::from_slice(&std::fs::read(root.join("state.json")).unwrap()).unwrap();
    state.running.insert(
        id.clone(),
        orch_domain::RunningEntry {
            task_id: id.clone(),
            agent_id: agent.clone(),
            run_id: "run_broken".into(),
            pid,
            started_at: "2026-12-06T00:00:00Z".into(),
            last_event_at: "2026-12-06T00:00:00Z".into(),
            remote: None,
        },
    );
    std::fs::write(root.join("state.json"), serde_json::to_vec(&state).unwrap()).unwrap();
    std::fs::create_dir_all(root.join("runs")).unwrap();
    std::fs::write(root.join("runs/run_broken.json"), b"").unwrap();
    std::fs::write(root.join("runs/run_broken.jsonl"), EVENTS).unwrap();
    (project, id, agent)
}

async fn dead_reservation(start_dead: bool) {
    use std::sync::{Arc, atomic::Ordering};
    let (project, id, agent) = seeded_reservation(4321).await;
    let processes = Arc::new(ReservedProcesses::default());
    if start_dead {
        processes.dead.lock().unwrap().push(4321);
    }
    let summary = project
        .project_root()
        .join(".orchestry/runs/run_broken.json");
    let held = summary.with_extension("held");
    if !start_dead {
        std::fs::rename(&summary, &held).unwrap();
    }
    let daemon = DaemonHarness::builder()
        .processes(processes.clone())
        .on_socket()
        .maintenance_timer(!start_dead)
        .start_in(project.project_root())
        .await
        .unwrap();
    if !start_dead {
        std::fs::rename(&held, &summary).unwrap();
    }
    let mut raw = Raw::session(&daemon, "cli", "normal").await;
    let runs = project.project_root().join(".orchestry/runs");
    if !start_dead {
        assert!(
            daemon
                .engine()
                .state
                .read()
                .await
                .unwrap()
                .running
                .contains_key(&id)
        );
        let refused = raw.request(5, "task.cancel", json!({"id": id})).await;
        assert!(
            refused["err"]["message"]
                .as_str()
                .unwrap()
                .contains("not signalled; reservation retained")
        );
        assert_eq!(task_status(&mut raw, &id).await, "retrying");
        processes.dead.lock().unwrap().push(4321);
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            loop {
                if !daemon
                    .engine()
                    .state
                    .read()
                    .await
                    .unwrap()
                    .running
                    .contains_key(&id)
                {
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("dispatch-off maintenance must release the dead reservation");
    }
    assert!(
        !daemon
            .engine()
            .state
            .read()
            .await
            .unwrap()
            .running
            .contains_key(&id)
    );
    assert_eq!(
        daemon
            .engine()
            .agents
            .get(&agent)
            .await
            .unwrap()
            .unwrap()
            .status,
        orch_domain::AgentStatus::Idle
    );
    let recovered = daemon.engine().tasks.get(&id).await.unwrap().unwrap();
    assert_eq!(recovered.status, orch_domain::TaskStatus::Cancelled);
    let diagnostic = recovered.feedback.unwrap();
    assert!(
        diagnostic.contains("run_broken")
            && diagnostic.contains("outcome unknown")
            && diagnostic.contains("earlier feedback"),
        "{diagnostic}"
    );
    for _ in 0..2 {
        daemon
            .engine()
            .orchestrator
            .daemon_reconcile_dead_local_runs()
            .await
            .unwrap();
        daemon.step_dispatch().await.unwrap();
        let _ = raw.request(6, "task.cancel", json!({"id": id})).await;
        preserved(&runs);
        assert_eq!(
            daemon
                .engine()
                .tasks
                .get(&id)
                .await
                .unwrap()
                .unwrap()
                .feedback
                .as_deref(),
            Some(diagnostic.as_str())
        );
    }
    assert_eq!(processes.signals.load(Ordering::SeqCst), 0);
    daemon.shutdown().await.unwrap();
    if start_dead {
        let restarted = DaemonHarness::builder()
            .processes(processes.clone())
            .on_socket()
            .maintenance_timer(false)
            .start_in(project.project_root())
            .await
            .unwrap();
        assert_eq!(
            restarted
                .engine()
                .tasks
                .get(&id)
                .await
                .unwrap()
                .unwrap()
                .feedback
                .as_deref(),
            Some(diagnostic.as_str())
        );
        preserved(&runs);
        restarted.shutdown().await.unwrap();
        assert_eq!(processes.signals.load(Ordering::SeqCst), 0);
        preserved(&runs);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn dispatch_off_maintenance_releases_only_after_adopted_pid_dies() {
    dead_reservation(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn restart_recovers_dead_corrupt_summary_without_inventing_outcome() {
    dead_reservation(true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn live_and_invalid_pid_reservations_survive_ticks_cancel_and_restart_without_signals() {
    use std::sync::{Arc, atomic::Ordering};
    for pid in [0, u32::MAX, 4321] {
        let (project, id, _) = seeded_reservation(pid).await;
        let processes = Arc::new(ReservedProcesses::default());
        if pid != 4321 {
            processes.dead.lock().unwrap().push(pid);
        }
        for _ in 0..2 {
            let daemon = DaemonHarness::builder()
                .processes(processes.clone())
                .on_socket()
                .maintenance_timer(false)
                .start_in(project.project_root())
                .await
                .unwrap();
            let mut raw = Raw::session(&daemon, "cli", "normal").await;
            daemon.step_dispatch().await.unwrap();
            daemon
                .engine()
                .orchestrator
                .daemon_reconcile_dead_local_runs()
                .await
                .unwrap();
            let refused = raw.request(7, "task.cancel", json!({"id": id})).await;
            assert!(refused.get("err").is_some());
            assert!(
                daemon
                    .engine()
                    .state
                    .read()
                    .await
                    .unwrap()
                    .running
                    .contains_key(&id)
            );
            assert_eq!(task_status(&mut raw, &id).await, "retrying");
            preserved(&project.project_root().join(".orchestry/runs"));
            assert!(
                daemon.shutdown().await.is_err(),
                "unverified reservation must remain held"
            );
        }
        assert_eq!(processes.signals.load(Ordering::SeqCst), 0);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn registered_remote_corrupt_reservation_survives_restart_and_maintenance() {
    use std::sync::{Arc, atomic::Ordering};
    let (project, id, _) = seeded_reservation(4321).await;
    let root = project.project_root().join(".orchestry");
    let mut state: orch_domain::OrchestratorState =
        serde_json::from_slice(&std::fs::read(root.join("state.json")).unwrap()).unwrap();
    let entry = state.running.get_mut(&id).unwrap();
    entry.agent_id = "reserved@peer".into();
    entry.remote = Some(orch_domain::RemoteRunRef::new("peer", "exec_reserved"));
    std::fs::write(root.join("state.json"), serde_json::to_vec(&state).unwrap()).unwrap();
    let registry = orch_infra::storage::remote::FileRemoteStore::new(
        orch_infra::storage::Paths::new(project.project_root().to_path_buf()),
    );
    registry
        .add(orch_domain::RemoteConfig {
            alias: "peer".into(),
            addr: "127.0.0.1:1".into(),
            added_at: "2026-12-06T00:00:00Z".into(),
        })
        .await
        .unwrap();
    let processes = Arc::new(ReservedProcesses::default());
    processes.dead.lock().unwrap().push(4321);
    for _ in 0..2 {
        let daemon = DaemonHarness::builder()
            .processes(processes.clone())
            .on_socket()
            .maintenance_timer(false)
            .start_in(project.project_root())
            .await
            .unwrap();
        daemon.step_dispatch().await.unwrap();
        daemon
            .engine()
            .orchestrator
            .daemon_reconcile_dead_local_runs()
            .await
            .unwrap();
        let state = daemon.engine().state.read().await.unwrap();
        let entry = state.running.get(&id).expect("remote ownership retained");
        assert_eq!(entry.run_id, "run_broken");
        assert_eq!(
            entry.remote.as_ref().unwrap().phase,
            orch_domain::RemotePhase::Unknown
        );
        assert_eq!(
            daemon
                .engine()
                .tasks
                .get(&id)
                .await
                .unwrap()
                .unwrap()
                .feedback
                .as_deref(),
            Some("earlier feedback")
        );
        preserved(&root.join("runs"));
        daemon.shutdown().await.unwrap();
        preserved(&root.join("runs"));
    }
    assert_eq!(processes.signals.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn startup_propagates_summary_io_error_instead_of_publishing_ready() {
    let daemon = DaemonHarness::builder()
        .maintenance_timer(false)
        .start()
        .await
        .unwrap();
    let project = daemon.quiesce().await.unwrap();
    let broken = project.project_root().join(".orchestry/runs/io.json");
    std::fs::create_dir_all(&broken).unwrap();
    let result = DaemonHarness::builder()
        .maintenance_timer(false)
        .on_socket()
        .start_in(project.project_root())
        .await;
    match result {
        Err(orch_daemon::DaemonError::Core(orch_core::Error::Io { path, .. })) => {
            assert_eq!(path.as_deref(), Some(broken.as_path()))
        }
        Err(error) => panic!("expected distinct I/O failure: {error:?}"),
        Ok(daemon) => {
            daemon.shutdown().await.unwrap();
            panic!("I/O failure must gate READY");
        }
    }
}

#[tokio::test]
async fn failed_feedback_write_retains_durable_reservation_until_recovery() {
    use std::sync::{Arc, atomic::Ordering};
    let (project, id, _) = seeded_reservation(4321).await;
    let root = project.project_root().join(".orchestry");
    let index = root.join("tasks/_index.json");
    let original = std::fs::read(&index).unwrap();
    std::fs::remove_file(&index).unwrap();
    std::fs::create_dir(&index).unwrap();
    let processes = Arc::new(ReservedProcesses::default());
    processes.dead.lock().unwrap().push(4321);
    let result = DaemonHarness::builder()
        .processes(processes.clone())
        .maintenance_timer(false)
        .on_socket()
        .start_in(project.project_root())
        .await;
    assert!(matches!(
        result,
        Err(orch_daemon::DaemonError::Core(orch_core::Error::Io { .. }))
    ));
    let state: orch_domain::OrchestratorState =
        serde_json::from_slice(&std::fs::read(root.join("state.json")).unwrap()).unwrap();
    assert_eq!(state.running[&id].run_id, "run_broken");
    preserved(&root.join("runs"));
    std::fs::remove_dir(&index).unwrap();
    std::fs::write(&index, original).unwrap();
    let recovered = DaemonHarness::builder()
        .processes(processes.clone())
        .maintenance_timer(false)
        .on_socket()
        .start_in(project.project_root())
        .await
        .unwrap();
    assert!(
        !recovered
            .engine()
            .state
            .read()
            .await
            .unwrap()
            .running
            .contains_key(&id)
    );
    let feedback = recovered
        .engine()
        .tasks
        .get(&id)
        .await
        .unwrap()
        .unwrap()
        .feedback
        .unwrap();
    assert_eq!(feedback.matches("outcome unknown").count(), 1);
    assert!(feedback.contains("run_broken") && feedback.contains("earlier feedback"));
    recovered.shutdown().await.unwrap();
    preserved(&root.join("runs"));
    assert_eq!(processes.signals.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn empty_task_history_still_propagates_io_after_corrupt_summaries() {
    let daemon = DaemonHarness::builder()
        .maintenance_timer(false)
        .start()
        .await
        .unwrap();
    assert!(
        daemon
            .engine()
            .tasks
            .list(&Default::default())
            .await
            .unwrap()
            .is_empty()
    );
    let runs = daemon.project_root().join(".orchestry/runs");
    std::fs::create_dir_all(&runs).unwrap();
    // Multiple parse failures exercise validation beyond the first read batch.
    for n in 0..32 {
        std::fs::write(runs.join(format!("corrupt_{n}.json")), b"").unwrap();
    }
    let unreadable = runs.join("io.json");
    std::fs::create_dir(&unreadable).unwrap();
    assert!(
        matches!(
            daemon.engine().runs.list_all().await,
            Err(orch_core::Error::Serde { .. })
        ),
        "fixture must encounter malformed metadata before I/O"
    );
    let execution = daemon.engine().orchestrator.execution_history().await;
    // A correctly propagated I/O error also refuses orderly stop. Remove
    // only the synthetic injection to quiesce, then restore it before restart.
    std::fs::remove_dir(&unreadable).unwrap();
    let project = daemon.quiesce().await.unwrap();
    std::fs::create_dir(&unreadable).unwrap();
    let restart = DaemonHarness::builder()
        .maintenance_timer(false)
        .on_socket()
        .start_in(project.project_root())
        .await;
    let refused = match restart {
        Err(orch_daemon::DaemonError::Core(orch_core::Error::Io { path, .. })) => {
            assert_eq!(path.as_deref(), Some(unreadable.as_path()));
            true
        }
        Err(error) => panic!("expected I/O refusal: {error:?}"),
        Ok(daemon) => {
            daemon.shutdown().await.unwrap();
            false
        }
    };
    assert!(
        matches!(execution, Err(orch_core::Error::Io { .. })) && refused,
        "empty-task execution must still validate the remaining summaries before READY"
    );
    for n in 0..32 {
        assert_eq!(
            std::fs::read(runs.join(format!("corrupt_{n}.json"))).unwrap(),
            b""
        );
    }
}
