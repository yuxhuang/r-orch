#![cfg(feature = "testing")]
//! Regressions for #657, using only an isolated file-backed daemon and fake agents.

mod support;

use orch_daemon::testing::DaemonHarness;
use serde_json::json;
use support::{Raw, ok, shell_agent, task, task_status};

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
        .start()
        .await
        .unwrap();
    let mut raw = Raw::session(&daemon, "cli", "normal").await;
    let agent = shell_agent(&mut raw, &daemon, "independent", "exit 0").await;
    let id = task(&mut raw, "independent work", json!({"assignee": agent})).await;
    let runs = corrupt_history(&daemon);
    let reply = raw
        .request(1, "dispatch.run_task", json!({"task_id": id}))
        .await;
    preserved(&runs);
    ok(&reply);
    assert_eq!(task_status(&mut raw, &id).await, "review");
    assert!(daemon.engine().run_service.get("run_broken").await.is_err());
    assert!(daemon.engine().run_service.list_all().await.is_err());
    // The synthetic corrupt history must not make shutdown alter the evidence.
    std::fs::remove_file(runs.join("run_broken.json")).unwrap();
    daemon.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn queued_cancel_response_agrees_with_persisted_state_despite_corrupt_history() {
    let daemon = DaemonHarness::builder()
        .maintenance_timer(false)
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
    std::fs::remove_file(runs.join("run_broken.json")).unwrap();
    daemon.shutdown().await.unwrap();
}
