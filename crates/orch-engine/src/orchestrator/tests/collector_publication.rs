//! Each collector input releases its own operation before awaiting another.
use super::harness::{Harness, NOW_ISO};
use futures::StreamExt;
use orch_core::adapter::{AgentEvent, AgentEventKind};
use orch_core::remote::RemoteRunEvent;
use orch_core::test_support::make_run;
use orch_domain::OrchestratorEvent;
use std::time::Duration;
use tokio_util::sync::CancellationToken;

async fn drive_stream(remote: bool) {
    let temp = tempfile::tempdir().unwrap();
    let h = Harness::builder()
        .project_root(temp.path().to_owned())
        .build();
    h.runs.seed(orch_domain::Run {
        id: "run_stream".into(),
        ..make_run()
    });
    let boundary = h.bus.operation_boundary();
    let (observed, mut observations) = tokio::sync::mpsc::unbounded_channel();
    let callback_boundary = boundary.clone();
    let _listener = h.bus.on_any(move |event| {
        if let OrchestratorEvent::AgentOutput { data, .. } = event {
            let _ = observed.send((data.clone(), callback_boundary.current_commit_seq()));
        }
    });
    let (input, receiver) = tokio::sync::mpsc::channel(1);
    let stream = futures::stream::unfold(receiver, |mut receiver| async move {
        receiver.recv().await.map(|event| (event, receiver))
    })
    .boxed();
    let orchestrator = h.orchestrator.clone();
    let collector = tokio::spawn(async move {
        if remote {
            orchestrator
                .collect_remote_events(
                    stream.map(RemoteRunEvent::Event).boxed(),
                    "run_stream",
                    "tsk_stream",
                    "agent@worker",
                    false,
                    CancellationToken::new(),
                )
                .await
        } else {
            orchestrator
                .collect_events(stream.map(Ok).boxed(), "run_stream", "tsk_stream", "agent")
                .await
        }
    });
    let mut before = boundary.current_commit_seq();
    for k in 0..3 {
        tokio::time::timeout(
            Duration::from_secs(2),
            input.send(AgentEvent::new(
                AgentEventKind::Output,
                NOW_ISO,
                serde_json::json!({"text": format!("output_{k}")}),
            )),
        )
        .await
        .expect("collector stopped reading")
        .unwrap();
        let (data, seq) = tokio::time::timeout(Duration::from_secs(2), observations.recv())
            .await
            .expect("collector held the operation across the next input wait")
            .unwrap();
        assert!(data.contains(&format!("output_{k}")));
        assert!(
            seq > before,
            "input must commit before next input is supplied"
        );
        assert!(!collector.is_finished(), "stream remains open");
        assert!(observations.try_recv().is_err(), "one output per input");
        before = seq;
    }
    collector.abort();
    assert!(
        tokio::time::timeout(Duration::from_secs(2), collector)
            .await
            .expect("collector abort")
            .unwrap_err()
            .is_cancelled()
    );
}

#[tokio::test]
async fn local_collector_releases_each_input_before_awaiting_the_next() {
    drive_stream(false).await;
}

#[tokio::test]
async fn remote_collector_releases_each_input_before_awaiting_the_next() {
    drive_stream(true).await;
}

#[derive(Default)]
struct Custody {
    acquired: std::sync::atomic::AtomicUsize,
    released: std::sync::atomic::AtomicUsize,
    published: std::sync::atomic::AtomicUsize,
}

struct Guard(std::sync::Arc<Custody>);
impl orch_core::remote::RunSupervision for Guard {}
impl Drop for Guard {
    fn drop(&mut self) {
        self.0
            .released
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    }
}

struct CustodyTap {
    custody: std::sync::Arc<Custody>,
    orchestrator: super::super::Orchestrator,
}
impl orch_core::remote::RunEventTap for CustodyTap {
    fn supervise(
        &self,
        task_id: &str,
        run_id: &str,
    ) -> Option<Box<dyn orch_core::remote::RunSupervision>> {
        assert_eq!((task_id, run_id), ("tsk_stream", "run_stream"));
        // Acquiring the write lock here proves the collector released its read lock.
        assert!(self.orchestrator.inner.event_tap.try_write().is_ok());
        self.custody
            .acquired
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Some(Box::new(Guard(self.custody.clone())))
    }
    fn record(&self, _: &str, _: &str, _: &AgentEvent) {
        assert_eq!(
            self.custody
                .released
                .load(std::sync::atomic::Ordering::SeqCst),
            0
        );
    }
}
impl orch_core::usage::RunUsageObserver for Custody {
    fn run_usage_observed(&self, run_id: &str, _: &orch_core::usage::RunUsage) {
        assert_eq!(run_id, "run_stream");
        assert_eq!(self.released.load(std::sync::atomic::Ordering::SeqCst), 1);
        self.published
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    }
}

async fn custody_lifecycle(fail_record: bool, cancel: bool) {
    use std::sync::{Arc, atomic::Ordering};
    let temp = tempfile::tempdir().unwrap();
    let h = Harness::builder()
        .project_root(temp.path().to_owned())
        .tasks([orch_domain::Task {
            id: "tsk_stream".into(),
            status: orch_domain::TaskStatus::InProgress,
            ..orch_core::test_support::make_task()
        }])
        .agents([orch_domain::Agent {
            id: "agent".into(),
            ..orch_core::test_support::make_agent()
        }])
        .state(super::harness::state_running(
            "tsk_stream",
            "agent",
            "run_stream",
            0,
            NOW_ISO,
        ))
        .build();
    h.load_state().await.unwrap();
    h.runs.seed(orch_domain::Run {
        id: "run_stream".into(),
        ..make_run()
    });
    let custody = Arc::new(Custody::default());
    h.orchestrator.set_run_event_tap(Arc::new(CustodyTap {
        custody: custody.clone(),
        orchestrator: h.orchestrator.clone(),
    }));
    h.orchestrator.set_run_usage_observer(custody.clone());
    let terminal_custody = custody.clone();
    let _listener = h.bus.on_any(move |event| {
        if matches!(
            event,
            OrchestratorEvent::AgentCompleted { .. } | OrchestratorEvent::TaskStatusChanged { .. }
        ) {
            assert_eq!(terminal_custody.released.load(Ordering::SeqCst), 1);
        }
    });
    let (input, receiver) = tokio::sync::mpsc::channel(1);
    let stream = futures::stream::unfold(receiver, |mut receiver| async move {
        receiver.recv().await.map(|event| (event, receiver))
    })
    .boxed();
    let mut collector = Box::pin(h.orchestrator.collect_events_observing(
        stream,
        "run_stream",
        "tsk_stream",
        "agent",
        Some(super::super::collect::UsageSeed {
            adapter: "shell",
            requested_model: None,
        }),
    ));
    assert!(futures::poll!(&mut collector).is_pending());
    assert_eq!(custody.acquired.load(Ordering::SeqCst), 1);
    assert_eq!(custody.released.load(Ordering::SeqCst), 0);
    if cancel {
        drop(collector);
        assert_eq!(custody.published.load(Ordering::SeqCst), 0);
    } else {
        if fail_record {
            h.runs.faults.fail_once("record failure");
        }
        input
            .send(Ok(AgentEvent::new(
                AgentEventKind::Output,
                NOW_ISO,
                serde_json::json!({"text":"hello"}),
            )))
            .await
            .unwrap();
        drop(input);
        let result = collector.await;
        assert_eq!(result.is_err(), fail_record);
        if fail_record {
            assert!(result.unwrap_err().to_string().contains("record failure"));
        }
        assert_eq!(custody.published.load(Ordering::SeqCst), 1);
        if !fail_record {
            assert_eq!(
                h.runs.peek("run_stream").unwrap().status,
                orch_domain::RunStatus::Succeeded
            );
            assert!(h.events().iter().any(|event| matches!(
                event,
                OrchestratorEvent::AgentCompleted { success: true, .. }
            )));
        }
    }
    assert_eq!(custody.released.load(Ordering::SeqCst), 1);
    // Break the test-only tap/orchestrator ownership cycle.
    h.orchestrator.inner.event_tap.write().unwrap().take();
}

#[tokio::test]
async fn owned_guard_revoked_before_terminal_publication() {
    custody_lifecycle(false, false).await;
}
#[tokio::test]
async fn owned_guard_revoked_before_record_error_publication() {
    custody_lifecycle(true, false).await;
}
#[tokio::test]
async fn owned_guard_revoked_once_when_pending_collector_dropped() {
    custody_lifecycle(false, true).await;
}

struct LegacyTap(std::sync::Arc<std::sync::atomic::AtomicUsize>);
impl orch_core::remote::RunEventTap for LegacyTap {
    fn record(&self, _: &str, _: &str, _: &AgentEvent) {
        self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    }
}
#[tokio::test]
async fn legacy_default_supervision_still_publishes_output() {
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };
    let temp = tempfile::tempdir().unwrap();
    let h = Harness::builder()
        .project_root(temp.path().to_owned())
        .build();
    h.runs.seed(orch_domain::Run {
        id: "run_stream".into(),
        ..make_run()
    });
    let recorded = Arc::new(AtomicUsize::new(0));
    h.orchestrator
        .set_run_event_tap(Arc::new(LegacyTap(recorded.clone())));
    h.orchestrator
        .collect_events(
            futures::stream::iter([Ok(AgentEvent::new(
                AgentEventKind::Output,
                NOW_ISO,
                serde_json::json!({"text":"legacy output"}),
            ))])
            .boxed(),
            "run_stream",
            "tsk_stream",
            "agent",
        )
        .await
        .unwrap();
    assert_eq!(recorded.load(Ordering::SeqCst), 1);
    assert!(h.events().iter().any(|event| matches!(event, OrchestratorEvent::AgentOutput { data, .. } if data.contains("legacy output"))));
}
