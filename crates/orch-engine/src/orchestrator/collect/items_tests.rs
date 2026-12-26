//! The collector over items that pair a model observation with an event
//! (TRAITS-FROZEN Amendment 7, ADR 0040).
//!
//! Every fixture is synthetic and in memory. Each script
//! also runs through the event entry point, the baseline whose stored records
//! the item entry point must equal byte for byte.

use std::cell::Cell;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};

use futures::StreamExt;
use futures::stream::BoxStream;
use orch_core::UsageFeed;
use orch_core::adapter::{AdapterError, AgentEvent, AgentEventKind};
use orch_core::test_support::{make_agent, make_run, make_task};
use orch_core::usage::{RunUsage, RunUsageObserver};
use orch_domain::{AdapterErrorKind, RetryEntry, Run, RunEvent, RunStatus, TaskStatus};
use serde_json::{Value, json};

use super::{MODELS_BESIDE_APPLIED, UsageSeed};
use crate::orchestrator::tests::harness::{Harness, NOW_ISO, iso_before, state_running};

const PRIOR: &str = "synthetic/prior";
const BESIDE: &str = "synthetic/wrapper";
const KINDS: [AgentEventKind; 2] = [AgentEventKind::Done, AgentEventKind::Error];

type Items = BoxStream<'static, Result<(AgentEvent, Option<String>), AdapterError>>;

/// What the adapter does between two polls of its stream.
#[derive(Clone)]
enum Step {
    /// A suppressed record, offered to the feed.
    Dropped(Value),
    /// The daemon begins shutting down before this poll yields.
    Shutdown,
    /// An event, with what was observed beside it.
    Item(AgentEvent, Option<&'static str>),
    /// The stream throws.
    Fail(AdapterError),
}

#[derive(Clone, Copy)]
enum Entry {
    Events,
    Items,
}

#[derive(Default)]
struct Published(Mutex<Vec<RunUsage>>);

impl RunUsageObserver for Published {
    fn run_usage_observed(&self, _run_id: &str, usage: &RunUsage) {
        self.0.lock().unwrap().push(usage.clone());
    }
}

struct Ran {
    /// The one publication of the run's usage.
    usage: RunUsage,
    /// How many item observations were applied.
    applied: usize,
    /// The error the collector returned.
    error: Option<String>,
    /// The stored run events, run and task, as serialized.
    records: [String; 3],
    stored: usize,
    status: RunStatus,
    run: Run,
    events: Vec<RunEvent>,
    task_status: TaskStatus,
    retries: Vec<RetryEntry>,
}

fn terminal(kind: AgentEventKind, part_model: Option<&str>) -> AgentEvent {
    let mut data = json!({
        "reason": if kind == AgentEventKind::Error { "error" } else { "stop" },
        "tokens": {"input": 3, "output": 0},
    });
    if let Some(model) = part_model {
        data["model"] = json!(model);
    }
    AgentEvent::new(kind, NOW_ISO, data)
}

fn suppressed(model: &str) -> Step {
    Step::Dropped(json!({
        "type": "step_start",
        "part": {"model": model, "tokens": {"input": 8, "reasoning": 2}},
    }))
}

async fn run(entry: Entry, prior: Option<&str>, steps: Vec<Step>, fail_store: bool) -> Ran {
    run_stream(entry, prior, fail_store, |h, feed| scripted(h, feed, steps)).await
}

async fn run_stream(
    entry: Entry,
    prior: Option<&str>,
    fail_store: bool,
    stream: impl FnOnce(&Harness, &UsageFeed) -> Items,
) -> Ran {
    let temp = tempfile::tempdir().unwrap();
    let h = Harness::builder()
        .project_root(temp.path().to_owned())
        .tasks([orch_domain::Task {
            id: "tsk_stream".into(),
            status: orch_domain::TaskStatus::InProgress,
            ..make_task()
        }])
        .agents([orch_domain::Agent {
            id: "agent".into(),
            ..make_agent()
        }])
        .state(state_running(
            "tsk_stream",
            "agent",
            "run_stream",
            0,
            &iso_before(60_000),
        ))
        .build();
    // Settlement of this test's synthetic run must not schedule legacy work.
    h.orchestrator
        .inner
        .single_task_runs
        .lock()
        .await
        .insert("tsk_stream".into());
    h.load_state().await.unwrap();
    h.runs.seed(orch_domain::Run {
        id: "run_stream".into(),
        ..make_run()
    });
    let published = Arc::new(Published::default());
    h.orchestrator.set_run_usage_observer(published.clone());
    let feed = UsageFeed::new("opencode");
    let stream = stream(&h, &feed);
    if fail_store {
        h.runs.faults.fail_once("record failure");
    }
    let seed = Some(UsageSeed {
        adapter: "opencode",
        requested_model: prior.map(str::to_owned),
        feed,
    });
    let applied_before = MODELS_BESIDE_APPLIED.with(Cell::get);
    let result = match entry {
        Entry::Items => {
            h.orchestrator
                .collect_items_observing(stream, "run_stream", "tsk_stream", "agent", seed)
                .await
        }
        Entry::Events => {
            h.orchestrator
                .collect_events_observing(
                    stream.map(|item| item.map(|(event, _)| event)).boxed(),
                    "run_stream",
                    "tsk_stream",
                    "agent",
                    seed,
                )
                .await
        }
    };
    let published = published.0.lock().unwrap().clone();
    assert_eq!(published.len(), 1, "exactly one publication");
    let events = h.runs.peek_events("run_stream");
    let run = h.runs.peek("run_stream").unwrap();
    let task = h.task("tsk_stream");
    Ran {
        usage: published[0].clone(),
        applied: MODELS_BESIDE_APPLIED.with(Cell::get) - applied_before,
        error: result.err().map(|error| error.to_string()),
        records: [
            serde_json::to_string(&events).unwrap(),
            serde_json::to_string(&run).unwrap(),
            serde_json::to_string(&task).unwrap(),
        ],
        stored: events.len(),
        status: run.status,
        run,
        events,
        task_status: task.status,
        retries: h.in_memory_state().await.retry_queue,
    }
}

fn scripted(h: &Harness, feed: &UsageFeed, steps: Vec<Step>) -> Items {
    futures::stream::unfold(
        (steps.into_iter(), feed.clone(), h.orchestrator.clone()),
        |(mut steps, feed, orchestrator)| async move {
            loop {
                let item = match steps.next()? {
                    Step::Dropped(record) => {
                        feed.observe_dropped(&record);
                        continue;
                    }
                    Step::Shutdown => {
                        orchestrator
                            .inner
                            .shutting_down
                            .store(true, Ordering::SeqCst);
                        continue;
                    }
                    Step::Item(event, beside) => Ok((event, beside.map(str::to_owned))),
                    Step::Fail(error) => Err(error),
                };
                return Some((item, (steps, feed, orchestrator)));
            }
        },
    )
    .boxed()
}

/// Run both entry points and require what neither observation may change:
/// stored bytes, event count, the outcome and every counter.
async fn both(prior: Option<&str>, steps: &[Step], fail_store: bool) -> (Ran, Ran) {
    let before = run(Entry::Events, prior, steps.to_vec(), fail_store).await;
    let after = run(Entry::Items, prior, steps.to_vec(), fail_store).await;
    assert_eq!(before.applied, 0);
    assert_eq!(after.records, before.records);
    assert_eq!(after.stored, before.stored);
    assert_eq!(after.error, before.error);
    assert_eq!(
        RunUsage {
            model: before.usage.model.clone(),
            ..after.usage.clone()
        },
        before.usage
    );
    (before, after)
}

#[tokio::test]
async fn a_consumed_item_applies_its_observation_once() {
    for kind in KINDS {
        for prior in [Some(PRIOR), None] {
            for fail in [false, true] {
                let mut steps = vec![Step::Item(terminal(kind, None), Some(BESIDE))];
                if fail {
                    steps.push(Step::Fail(AdapterError::new(
                        "OpenCode reported a failed step",
                        None,
                    )));
                }
                let (before, after) = both(prior, &steps, false).await;
                assert_eq!(after.applied, 1, "{kind:?} {prior:?} {fail}");
                assert_eq!(before.usage.model.as_deref(), prior);
                assert_eq!(after.usage.model.as_deref(), Some(BESIDE));
                assert_eq!(after.usage.tokens_input, Some(3));
                assert_eq!(after.usage.tokens_output, Some(0));
                assert_eq!(after.usage.tokens_reasoning, None);
                assert_eq!(after.stored, 1);
            }
        }
    }
}

#[tokio::test]
async fn an_item_discarded_at_the_cutoff_takes_its_observation_with_it() {
    for kind in KINDS {
        for prior in [Some(PRIOR), None] {
            for earlier in [None, Some("synthetic/earlier")] {
                let mut steps: Vec<Step> = earlier.into_iter().map(suppressed).collect();
                steps.push(Step::Shutdown);
                steps.push(Step::Item(terminal(kind, None), Some(BESIDE)));
                let (_, after) = both(prior, &steps, false).await;
                assert_eq!(after.applied, 0, "{kind:?} {prior:?} {earlier:?}");
                assert_eq!(after.stored, 0);
                // The final drain still applies what preceded the discard.
                assert_eq!(after.usage.model.as_deref(), earlier.or(prior));
                assert_eq!(after.usage.tokens_input, earlier.map(|_| 8));
                assert_eq!(after.usage.tokens_output, None);
            }
        }
    }
}

#[tokio::test]
async fn suppressed_records_keep_their_stream_order_around_an_observation() {
    for kind in KINDS {
        let item = Step::Item(terminal(kind, None), Some(BESIDE));
        let (before, after) = both(
            Some(PRIOR),
            &[suppressed("synthetic/earlier"), item.clone()],
            false,
        )
        .await;
        assert_eq!(before.usage.model.as_deref(), Some("synthetic/earlier"));
        assert_eq!(after.usage.model.as_deref(), Some(BESIDE));
        assert_eq!(after.usage.tokens_reasoning, Some(2));
        assert_eq!(after.applied, 1);

        // A later record is applied by the final drain, after the observation.
        let (_, after) = both(Some(PRIOR), &[item, suppressed("synthetic/later")], false).await;
        assert_eq!(after.usage.model.as_deref(), Some("synthetic/later"));
        assert_eq!(after.usage.tokens_input, Some(8));
        assert_eq!(after.applied, 1);
    }
}

#[tokio::test]
async fn an_item_without_an_observation_leaves_the_event_to_decide() {
    for kind in KINDS {
        for (part, prior, expected) in [
            (Some("synthetic/part"), Some(PRIOR), Some("synthetic/part")),
            (None, Some(PRIOR), Some(PRIOR)),
            (None, None, None),
        ] {
            let steps = [Step::Item(terminal(kind, part), None)];
            let (_, after) = both(prior, &steps, false).await;
            assert_eq!(after.applied, 0, "{kind:?} {part:?} {prior:?}");
            assert_eq!(after.usage.model.as_deref(), expected);
        }
    }
}

#[tokio::test]
async fn an_observation_is_not_carried_to_the_next_event() {
    let (_, after) = both(
        Some(PRIOR),
        &[
            Step::Item(terminal(AgentEventKind::Error, None), Some(BESIDE)),
            Step::Item(terminal(AgentEventKind::Done, Some("synthetic/part")), None),
        ],
        false,
    )
    .await;
    assert_eq!(after.applied, 1);
    assert_eq!(after.usage.model.as_deref(), Some("synthetic/part"));
    assert_eq!(after.stored, 2);
}

#[tokio::test]
async fn an_event_that_fails_to_store_has_already_consumed_its_observation() {
    for kind in KINDS {
        let steps = [Step::Item(terminal(kind, None), Some(BESIDE))];
        let (_, after) = both(Some(PRIOR), &steps, true).await;
        assert!(after.error.as_deref().unwrap().contains("record failure"));
        assert_eq!(after.applied, 1);
        assert_eq!(after.usage.model.as_deref(), Some(BESIDE));
    }
}

#[tokio::test]
async fn terminal_outcomes_and_diagnostics_survive_consumption_and_discard() {
    for kind in KINDS {
        for code in [0, 1] {
            for diagnostic in [None, Some("HTTP 401 unauthorized")] {
                let mut event = terminal(kind, None);
                if let Some(text) = diagnostic {
                    event.data["error"] = json!(text);
                }
                let diagnostic_kind = if diagnostic.is_some() {
                    AdapterErrorKind::AuthFailed
                } else {
                    AdapterErrorKind::Unknown
                };
                if kind == AgentEventKind::Error {
                    event.error_kind = Some(diagnostic_kind);
                }
                for cutoff in [false, true] {
                    let mut steps = vec![suppressed("synthetic/earlier")];
                    if cutoff {
                        steps.push(Step::Shutdown);
                    }
                    steps.push(Step::Item(event.clone(), Some(BESIDE)));
                    if kind == AgentEventKind::Error {
                        steps.push(Step::Fail(if code == 0 {
                            AdapterError::with_kind(
                                "OpenCode reported a failed step",
                                diagnostic_kind,
                                Some(code),
                            )
                        } else {
                            AdapterError::new("OpenCode process exited with code 1", Some(code))
                        }));
                    }
                    let (before, after) = both(Some(PRIOR), &steps, false).await;
                    assert_eq!(before.usage.model.as_deref(), Some("synthetic/earlier"));
                    assert_eq!(after.usage.tokens_reasoning, Some(2));
                    assert_eq!(after.applied, usize::from(!cutoff));
                    assert_eq!(after.stored, usize::from(!cutoff));
                    if cutoff {
                        assert_eq!(after.usage.model, before.usage.model);
                        assert_eq!(after.usage.tokens_input, Some(8));
                    } else {
                        assert_eq!(after.usage.model.as_deref(), Some(BESIDE));
                        assert_eq!(after.usage.tokens_input, Some(3));
                        assert_eq!(after.usage.tokens_output, Some(0));
                        let status = if kind == AgentEventKind::Done {
                            RunStatus::Succeeded
                        } else {
                            RunStatus::Failed
                        };
                        assert_eq!(after.status, status);
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod parser_tests {
    use super::*;
    use orch_core::adapter::{Adapter, ExecuteParams};
    use orch_core::process::{EnvInheritance, ExitOutcome};
    use orch_core::test_support::{FakeProcessManager, FixedClock};
    use orch_domain::RunEventType;
    use orch_infra::adapters::OpenCodeAdapter;

    async fn open_code(entry: Entry, code: i32, records: &[Value], cutoff: bool) -> Ran {
        let lines: Vec<_> = records.iter().map(Value::to_string).collect();
        run_stream(entry, Some(PRIOR), false, |h, feed| {
            let processes = FakeProcessManager::new()
                .with_pid(4242)
                .with_stdout_lines(&lines)
                .with_exit(ExitOutcome {
                    code: Some(code),
                    signal: None,
                });
            let adapter =
                OpenCodeAdapter::new(Arc::new(processes)).with_clock(Arc::new(FixedClock::new()));
            let params = ExecuteParams {
                prompt: "synthetic usage".into(),
                system_prompt: None,
                workspace: "/synthetic/workspace".into(),
                env: Default::default(),
                inherit_env: EnvInheritance::WithoutSecrets,
                config: Default::default(),
                cancel: Default::default(),
            };
            let stream = match entry {
                Entry::Items => {
                    adapter
                        .execute_observing_items(params, feed.clone())
                        .unwrap()
                        .1
                }
                Entry::Events => adapter
                    .execute_observing(params, feed.clone())
                    .unwrap()
                    .events
                    .map(|item| item.map(|event| (event, None)))
                    .boxed(),
            };
            let orchestrator = h.orchestrator.clone();
            stream
                .inspect(move |_| {
                    if cutoff {
                        orchestrator
                            .inner
                            .shutting_down
                            .store(true, Ordering::SeqCst);
                    }
                })
                .boxed()
        })
        .await
    }

    #[tokio::test]
    async fn suppressed_opencode_usage_survives_eof_and_stream_failure() {
        let step = json!({
            "type": "step_start",
            "model": "synthetic/quiet",
            "part": {"tokens": {"input": 0, "output": -1, "reasoning": 3,
                               "cache": {"read": 5, "write": null}}}
        });

        for (code, task_status) in [(0, TaskStatus::Done), (1, TaskStatus::Retrying)] {
            let records = [step.clone()];
            let before = open_code(Entry::Events, code, &records, false).await;
            let after = open_code(Entry::Items, code, &records, false).await;
            assert_eq!(before.records, after.records, "exit {code}");
            assert!(after.events.is_empty());
            assert_eq!(after.applied, 0);
            assert_eq!(after.task_status, task_status);
            assert_eq!(before.usage, RunUsage::new(Some(PRIOR), None));
            assert_eq!(
                after.usage,
                RunUsage {
                    model: Some("synthetic/quiet".into()),
                    tokens_input: Some(0),
                    tokens_reasoning: Some(3),
                    tokens_cache_read: Some(5),
                    ..RunUsage::default()
                },
            );
        }
    }

    #[tokio::test]
    async fn opencode_suppressed_reports_preserve_terminal_diagnostics_and_recovery() {
        for code in [0, 1] {
            for diagnostic in [None, Some("HTTP 401 unauthorized")] {
                for recovered in [false, true] {
                    let mut failure = json!({
                        "type": "step_finish",
                        "model": "synthetic/failed-wrapper",
                        "part": {
                            "reason": "error", "detail": "first provider diagnostic",
                            "tokens": {"input": 3, "output": 0}
                        }
                    });
                    if let Some(message) = diagnostic {
                        failure["part"]["message"] = json!(message);
                        failure["part"]["error"] = json!(message);
                    }
                    let mut records = vec![
                        json!({"type": "step_start", "part": {
                            "model": "synthetic/earlier",
                            "tokens": {"input": 9, "reasoning": 0, "cache": {"write": 4}}
                        }}),
                        failure.clone(),
                    ];
                    if recovered {
                        records.push(json!({
                            "type": "step_finish", "model": "synthetic/unused-wrapper",
                            "part": {"reason": "stop", "model": "synthetic/recovered",
                                     "tokens": {"input": 7, "output": 0}}
                        }));
                    }
                    let before = open_code(Entry::Events, code, &records, false).await;
                    let after = open_code(Entry::Items, code, &records, false).await;
                    assert_eq!(before.records, after.records);
                    assert_eq!(after.stored, 1 + usize::from(recovered));
                    assert_eq!(after.applied, 1);
                    assert_eq!(after.events[0].event_type, RunEventType::Error);
                    assert_eq!(
                        after.events[0].data.as_str().unwrap(),
                        failure["part"].to_string()
                    );

                    let (status, task, model, input, summary) = if recovered {
                        (
                            RunStatus::Succeeded,
                            TaskStatus::Done,
                            "synthetic/recovered",
                            7,
                            None,
                        )
                    } else {
                        let summary = if code == 0 {
                            "OpenCode reported a failed step"
                        } else {
                            "OpenCode process exited with code 1"
                        };
                        (
                            RunStatus::Failed,
                            TaskStatus::Retrying,
                            "synthetic/failed-wrapper",
                            3,
                            Some(summary),
                        )
                    };
                    assert_eq!(after.status, status);
                    assert_eq!(after.task_status, task);
                    assert_eq!(before.retries.len(), after.retries.len());
                    assert_eq!(after.retries.len(), usize::from(!recovered));
                    if let Some(retry) = after.retries.first() {
                        assert_eq!(retry.task_id, "tsk_stream");
                    }
                    assert_eq!(after.run.error.as_deref(), summary);
                    assert_eq!(after.run.tokens.unwrap().total, input);
                    assert_eq!(
                        after.usage,
                        RunUsage {
                            model: Some(model.into()),
                            tokens_input: Some(input as i64),
                            tokens_output: Some(0),
                            tokens_reasoning: Some(0),
                            tokens_cache_write: Some(4),
                            ..RunUsage::default()
                        },
                    );
                }
            }
        }
    }

    #[tokio::test]
    async fn opencode_cutoff_drains_only_suppressed_usage_before_the_item() {
        for reason in ["stop", "error"] {
            let records = [
                json!({"type": "step_start", "model": "synthetic/quiet", "part": {
                    "tokens": {"input": 0, "cache": {"read": 2}}
                }}),
                json!({"type": "step_finish", "model": "synthetic/discarded", "part": {
                    "reason": reason, "tokens": {"input": 9, "output": 8}
                }}),
                json!({"type": "step_start", "part": {"tokens": {"reasoning": 3}}}),
            ];

            let after = open_code(Entry::Items, 0, &records, true).await;
            assert!(after.events.is_empty());
            assert_eq!(after.applied, 0);
            assert_eq!(
                after.usage,
                RunUsage {
                    model: Some("synthetic/quiet".into()),
                    tokens_input: Some(0),
                    tokens_cache_read: Some(2),
                    ..RunUsage::default()
                }
            );
        }
    }
}
