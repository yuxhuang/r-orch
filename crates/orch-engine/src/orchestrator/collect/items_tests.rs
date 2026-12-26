//! The collector over items that pair a model observation with an event
//! (TRAITS-FROZEN Amendment 7, ADR 0040).
//!
//! Every fixture is synthetic and in memory: no child, no adapter. Each script
//! also runs through the event entry point, the baseline whose stored records
//! the item entry point must equal byte for byte.

use std::cell::Cell;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};

use futures::StreamExt;
use orch_core::UsageFeed;
use orch_core::adapter::{AdapterError, AgentEvent, AgentEventKind};
use orch_core::test_support::{make_agent, make_run, make_task};
use orch_core::usage::{RunUsage, RunUsageObserver};
use serde_json::{Value, json};

use super::{MODELS_BESIDE_APPLIED, UsageSeed};
use crate::orchestrator::tests::harness::{Harness, NOW_ISO, iso_before, state_running};

const PRIOR: &str = "synthetic/prior";
const BESIDE: &str = "synthetic/wrapper";
const KINDS: [AgentEventKind; 2] = [AgentEventKind::Done, AgentEventKind::Error];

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
    Fail(&'static str),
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

async fn run(entry: Entry, prior: Option<&str>, steps: &[Step], fail_store: bool) -> Ran {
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
    h.load_state().await.unwrap();
    h.runs.seed(orch_domain::Run {
        id: "run_stream".into(),
        ..make_run()
    });
    let published = Arc::new(Published::default());
    h.orchestrator.set_run_usage_observer(published.clone());
    let feed = UsageFeed::new("opencode");
    let stream = futures::stream::unfold(
        (
            steps.to_vec().into_iter(),
            feed.clone(),
            h.orchestrator.clone(),
        ),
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
                    Step::Fail(text) => Err(AdapterError::new(text, None)),
                };
                return Some((item, (steps, feed, orchestrator)));
            }
        },
    );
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
                .collect_items_observing(stream.boxed(), "run_stream", "tsk_stream", "agent", seed)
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
    Ran {
        usage: published[0].clone(),
        applied: MODELS_BESIDE_APPLIED.with(Cell::get) - applied_before,
        error: result.err().map(|error| error.to_string()),
        records: [
            serde_json::to_string(&events).unwrap(),
            serde_json::to_string(&h.runs.peek("run_stream")).unwrap(),
            serde_json::to_string(&h.task("tsk_stream")).unwrap(),
        ],
        stored: events.len(),
    }
}

/// Run both entry points and require what neither observation may change:
/// stored bytes, event count, the outcome and every counter.
async fn both(prior: Option<&str>, steps: &[Step], fail_store: bool) -> (Ran, Ran) {
    let before = run(Entry::Events, prior, steps, fail_store).await;
    let after = run(Entry::Items, prior, steps, fail_store).await;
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
                    steps.push(Step::Fail("OpenCode reported a failed step"));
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
