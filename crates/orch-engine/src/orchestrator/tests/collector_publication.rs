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
            feed: orch_core::UsageFeed::new("shell"),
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

// ── T28: the adapter's usage feed at the legacy collector (ADR 0033) ───────

mod feed {
    use super::{Harness, NOW_ISO, make_run};
    use futures::StreamExt;
    use orch_core::UsageFeed;
    use orch_core::adapter::{AdapterError, AgentEvent, AgentEventKind};
    use orch_core::usage::{RunUsage, RunUsageObserver};
    use orch_domain::OrchestratorEvent;
    use serde_json::{Value, json};
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};

    /// What the adapter does between two polls of its stream.
    #[derive(Clone)]
    enum Step {
        /// A record the parser read and dropped, offered to the feed.
        Dropped(Value),
        /// The daemon begins shutting down before this poll yields.
        Shutdown,
        /// The parser yields an event.
        Event(AgentEvent),
        /// The parser's stream throws.
        Fail(&'static str),
    }

    fn start(input: i64) -> Step {
        Step::Dropped(json!({"type": "turn.started", "usage": {"input_tokens": input}}))
    }

    /// A failure event as the Codex adapter emits it, reporting `input`.
    fn failure(input: i64) -> AgentEvent {
        AgentEvent::new(
            AgentEventKind::Error,
            NOW_ISO,
            json!({
                "message": "synthetic provider failure",
                "raw": {"type": "turn.failed", "usage": {"input_tokens": input}},
            }),
        )
    }

    fn message(text: &str) -> AgentEvent {
        AgentEvent::new(AgentEventKind::Output, NOW_ISO, json!({"text": text}))
    }

    #[derive(Default)]
    struct Published(Mutex<Vec<(String, RunUsage)>>);

    impl RunUsageObserver for Published {
        fn run_usage_observed(&self, run_id: &str, usage: &RunUsage) {
            self.0
                .lock()
                .unwrap()
                .push((run_id.to_owned(), usage.clone()));
        }
    }

    struct Ran {
        result: orch_core::error::Result<()>,
        published: Vec<(String, RunUsage)>,
        /// How many times the stream had been polled when each stored `Output`
        /// reached the bus.
        polls_at_output: Vec<usize>,
        stored: usize,
        polls: usize,
        /// The stall clock of the run's entry when the collector returned.
        last_event_at: Option<String>,
    }

    /// The instant the run's last event is seeded at: older than the fixed
    /// orchestrator clock, so a refresh would be visible.
    fn seeded_activity() -> String {
        super::super::harness::iso_before(60_000)
    }

    /// Run the real collector over a stream that behaves like the adapter's:
    /// each poll performs its `Dropped` steps, then yields the next item.
    async fn run(steps: Vec<Step>, fail_record_on_event: bool) -> Ran {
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
            .state(super::super::harness::state_running(
                "tsk_stream",
                "agent",
                "run_stream",
                0,
                &seeded_activity(),
            ))
            .build();
        h.load_state().await.unwrap();
        h.runs.seed(orch_domain::Run {
            id: "run_stream".into(),
            ..make_run()
        });
        let published = Arc::new(Published::default());
        h.orchestrator.set_run_usage_observer(published.clone());
        let polls = Arc::new(AtomicUsize::new(0));
        let polls_at_output = Arc::new(Mutex::new(Vec::new()));
        let (seen, recorded) = (polls.clone(), polls_at_output.clone());
        let _listener = h.bus.on_any(move |event| {
            if matches!(event, OrchestratorEvent::AgentOutput { .. }) {
                recorded.lock().unwrap().push(seen.load(Ordering::SeqCst));
            }
        });
        let feed = UsageFeed::new("codex");
        let adapter_feed = feed.clone();
        let orchestrator = h.orchestrator.clone();
        let counted = polls.clone();
        let stream = futures::stream::unfold(
            (steps.into_iter(), adapter_feed, orchestrator),
            move |(mut steps, feed, orchestrator)| {
                let counted = counted.clone();
                async move {
                    counted.fetch_add(1, Ordering::SeqCst);
                    loop {
                        match steps.next()? {
                            Step::Dropped(record) => feed.observe_dropped(&record),
                            Step::Shutdown => orchestrator
                                .inner
                                .shutting_down
                                .store(true, Ordering::SeqCst),
                            Step::Event(event) => {
                                return Some((Ok(event), (steps, feed, orchestrator)));
                            }
                            Step::Fail(text) => {
                                return Some((
                                    Err(AdapterError::new(text, None)),
                                    (steps, feed, orchestrator),
                                ));
                            }
                        }
                    }
                }
            },
        )
        .boxed();
        if fail_record_on_event {
            h.runs.faults.fail_once("record failure");
        }
        let result = h
            .orchestrator
            .collect_events_observing(
                stream,
                "run_stream",
                "tsk_stream",
                "agent",
                Some(super::super::super::collect::UsageSeed {
                    adapter: "codex",
                    requested_model: Some("requested/model".into()),
                    feed,
                }),
            )
            .await;
        let stored = h.runs.peek_events("run_stream").len();
        let last_event_at = h
            .orchestrator
            .inner
            .state
            .lock()
            .await
            .as_ref()
            .and_then(|state| state.running.get("tsk_stream"))
            .map(|entry| entry.last_event_at.clone());
        let published = published.0.lock().unwrap().clone();
        let polls_at_output = polls_at_output.lock().unwrap().clone();
        Ran {
            result,
            published,
            polls_at_output,
            stored,
            polls: polls.load(Ordering::SeqCst),
            last_event_at,
        }
    }

    fn only(ran: &Ran) -> &RunUsage {
        assert_eq!(ran.published.len(), 1, "exactly one publication");
        assert_eq!(ran.published[0].0, "run_stream");
        &ran.published[0].1
    }

    #[tokio::test]
    async fn a_start_before_an_event_is_applied_before_the_event_is_observed() {
        // TV-14, M-a and M-b: start 8, failure 3, EOF. The later report wins.
        let ran = run(vec![start(8), Step::Event(failure(3))], false).await;
        ran.result.as_ref().unwrap();
        assert_eq!(only(&ran).tokens_input, Some(3));
        assert_eq!(only(&ran).model.as_deref(), Some("requested/model"));
    }

    #[tokio::test]
    async fn a_start_after_the_last_event_is_applied_by_the_one_final_drain_at_eof() {
        let ran = run(vec![Step::Event(failure(3)), start(8), start(5)], false).await;
        ran.result.as_ref().unwrap();
        assert_eq!(only(&ran).tokens_input, Some(5));
        assert_eq!(ran.stored, 1, "the starts store nothing");
    }

    #[tokio::test]
    async fn a_stream_failure_publishes_the_prefix_once_and_keeps_the_baseline_outcome() {
        let ran = run(vec![start(8), Step::Fail("boom")], false).await;
        // The baseline records the run as failed and returns normally.
        ran.result.as_ref().unwrap();
        assert_eq!(only(&ran).tokens_input, Some(8));
    }

    #[tokio::test]
    async fn a_persistence_failure_publishes_once_with_the_event_it_observed() {
        // The failing event is observed before it is stored: the final drain
        // includes the start before it and the event's own report, and the
        // error is the baseline's.
        let ran = run(vec![start(8), Step::Event(failure(3))], true).await;
        assert!(
            ran.result
                .as_ref()
                .unwrap_err()
                .to_string()
                .contains("record failure")
        );
        assert_eq!(only(&ran).tokens_input, Some(3));

        let ran = run(vec![start(8), Step::Event(message("hello"))], true).await;
        assert!(
            ran.result
                .as_ref()
                .unwrap_err()
                .to_string()
                .contains("record failure")
        );
        assert_eq!(only(&ran).tokens_input, Some(8));
    }

    #[tokio::test]
    async fn a_start_does_not_refresh_the_stall_clock_when_storing_the_next_event_fails() {
        // M-e: the drain has no handle on the activity clock. The run ends in an
        // error before the event's own refresh, and the entry keeps the instant
        // its last stored event left.
        let ran = run(vec![start(8), Step::Event(message("hello"))], true).await;
        assert!(ran.result.is_err());
        assert_eq!(only(&ran).tokens_input, Some(8));
        assert_eq!(ran.last_event_at, Some(seeded_activity()));
    }

    #[tokio::test]
    async fn shutdown_publishes_the_parsed_prefix_and_not_the_event_it_discarded() {
        // E3: the event in hand is dropped unobserved, but the start parsed
        // before it is part of the consumed prefix.
        let ran = run(
            vec![
                Step::Event(failure(2)),
                start(8),
                Step::Shutdown,
                Step::Event(failure(3)),
                start(9),
            ],
            false,
        )
        .await;
        ran.result.as_ref().unwrap();
        assert_eq!(only(&ran).tokens_input, Some(8));
        assert_eq!(ran.stored, 1, "the discarded event is not stored");
        assert_eq!(ran.polls, 2, "nothing is polled after the discarded item");
    }

    #[tokio::test]
    async fn the_next_item_is_not_polled_before_the_current_one_is_processed() {
        // A1, at the collector: one poll for each event, all of it processed
        // (stored and published to the bus) before the next poll.
        let ran = run(
            vec![
                Step::Event(message("a")),
                start(8),
                Step::Event(message("b")),
                start(9),
                Step::Event(message("c")),
            ],
            false,
        )
        .await;
        ran.result.as_ref().unwrap();
        assert_eq!(ran.polls_at_output, [1, 2, 3]);
        assert_eq!(only(&ran).tokens_input, Some(9));
    }

    #[tokio::test]
    async fn a_run_with_no_feed_input_publishes_the_seed_as_the_baseline_does() {
        let ran = run(vec![Step::Event(message("hello"))], false).await;
        ran.result.as_ref().unwrap();
        assert_eq!(
            only(&ran),
            &RunUsage {
                model: Some("requested/model".into()),
                ..RunUsage::default()
            }
        );
    }
}
