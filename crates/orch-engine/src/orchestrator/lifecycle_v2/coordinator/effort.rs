//! Table-only effort diagnostics before native adapter start.

use crate::{events::EventBus, orchestrator::dispatch::EFFORT_DIAGNOSTIC_CONTEXT};
use orch_core::AdapterError;
use orch_domain::{
    AdapterKind, AgentConfig, EffortDispatch, OrchestratorEvent, plan_effort_dispatch,
};

pub(super) fn report(
    events: &EventBus,
    run: &str,
    agent: &str,
    adapter: &str,
    config: &AgentConfig,
) -> orch_core::Result<()> {
    let Ok(kind) = adapter.parse::<AdapterKind>() else {
        // The adapter registry owns refusals for an unknown adapter.
        return Ok(());
    };
    // Native assumes recent OpenCode. The pure plan supplies the warnings
    // and refusals. The adapter still selects its arguments from that plan.
    let plan = plan_effort_dispatch(adapter, config.model.as_deref(), config.effort);
    let diagnostics = match plan {
        EffortDispatch::Unset => return Ok(()),
        EffortDispatch::IgnoreLegacy { diagnostics }
        | EffortDispatch::Forward { diagnostics, .. } => diagnostics,
        EffortDispatch::Reject(rejection) => {
            let mut error = AdapterError::new(rejection.to_string(), None);
            if kind == AdapterKind::Opencode {
                error.message = format!("effort preparation failed: {error}");
            }
            return Err(error.into());
        }
    };
    for diagnostic in diagnostics
        .into_iter()
        .filter(|diagnostic| diagnostic.is_warning())
    {
        events.emit(OrchestratorEvent::OrchestratorError {
            error: diagnostic.to_string(),
            context: format!("{EFFORT_DIAGNOSTIC_CONTEXT} for run {run} (agent {agent})"),
            fatal: false,
        });
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use orch_domain::EffortWire;
    use orch_domain::ReasoningEffort::{self, High, Xhigh};
    use std::sync::{Arc, Mutex};

    const MODEL: &str = "openrouter/anthropic/claude-opus-5.5";
    const CONTEXT: &str = "effort preparation for run run_test (agent agt_test)";

    fn config(model: Option<&str>, effort: Option<ReasoningEffort>) -> AgentConfig {
        AgentConfig {
            model: model.map(str::to_owned),
            effort,
            ..Default::default()
        }
    }

    fn observe(
        events: &EventBus,
    ) -> (
        crate::events::Unsubscribe,
        Arc<Mutex<Vec<OrchestratorEvent>>>,
    ) {
        let seen = Arc::new(Mutex::new(Vec::new()));
        let capture = Arc::clone(&seen);
        let subscription = events.on_any(move |event| {
            capture.lock().expect("event capture").push(event.clone());
        });
        (subscription, seen)
    }

    #[test]
    fn reports_exact_run_start_warnings_for_all_adapters() {
        let unsupported = "legacy-ignored: this adapter exposes no generic effort; the stored value is ignored (clear it with --effort default)";
        let cases: [(&str, Option<&str>, &[&str]); 8] = [
            (
                "claude",
                Some("custom-claude"),
                &[
                    "capability-unknown: the model is not in r-orch's effort table; only the CLI's level spelling was checked",
                ],
            ),
            (
                "codex",
                None,
                &[
                    "capability-unknown: codex effort with no model: forwarding effort can bypass a managed new-thread model default, so codex may select a different model; set an explicit model to avoid this",
                ],
            ),
            ("cursor", Some("opaque#keep"), &[unsupported]),
            ("shell", None, &[unsupported]),
            (
                "opencode",
                None,
                &[
                    "legacy-ignored: opencode effort needs an explicit provider/model known to r-orch; the stored value is ignored (set a supported model or clear it with --effort default)",
                ],
            ),
            (
                "pi",
                Some("opaque:low"),
                &[
                    "clamp-possible: pi clamps the requested thinking level to the model's support; a non-reasoning model runs with thinking off",
                    "request-only: the explicit --thinking level takes precedence over the model's :level suffix",
                ],
            ),
            ("grok", None, &[]),
            (
                "antigravity",
                None,
                &[
                    "capability-unknown: no model is configured; the provider's default model decides which levels apply",
                ],
            ),
        ];
        for (adapter, model, expected) in cases {
            let events = EventBus::new();
            let (_subscription, seen) = observe(&events);
            report(
                &events,
                "run_test",
                "agt_test",
                adapter,
                &config(model, None),
            )
            .expect("unset effort is accepted");
            assert!(seen.lock().expect("event capture").is_empty(), "{adapter}");
            report(
                &events,
                "run_test",
                "agt_test",
                adapter,
                &config(model, Some(High)),
            )
            .expect("legacy effort is accepted");
            let seen = seen.lock().expect("event capture");
            assert_eq!(seen.len(), expected.len(), "{adapter}: {seen:?}");
            for (event, expected) in seen.iter().zip(expected) {
                assert!(
                    matches!(
                        event,
                        OrchestratorEvent::OrchestratorError { error, context, fatal: false }
                            if error == expected && context == CONTEXT
                    ),
                    "{adapter}: {event:?}"
                );
            }
        }
    }

    #[test]
    fn opencode_forward_uses_the_unchanged_model_variant() {
        let suffixed = format!("{MODEL}#high");
        for model in [MODEL, suffixed.as_str()] {
            let events = EventBus::new();
            let (_subscription, seen) = observe(&events);
            let config = config(Some(model), Some(High));
            report(&events, "run_test", "agt_test", "opencode", &config)
                .expect("table allows high");
            assert!(matches!(
                seen.lock().expect("event capture").as_slice(),
                [OrchestratorEvent::OrchestratorError { error, context, fatal: false }]
                    if error == "local-override-possible: a local opencode variant with the same name can replace the catalog variant's settings"
                        && context == CONTEXT
            ));

            assert!(matches!(
                plan_effort_dispatch("opencode", config.model.as_deref(), config.effort),
                EffortDispatch::Forward { wire: EffortWire::ModelVariant { model }, .. }
                    if model == suffixed
            ));
        }
    }

    #[test]
    fn rejects_disallowed_effort_at_the_pre_start_boundary() {
        let events = EventBus::new();
        let (_subscription, seen) = observe(&events);
        for (adapter, message) in [
            (
                "opencode",
                "effort preparation failed: r-orch does not accept effort `xhigh` for adapter `opencode` with model `<unset>`: opencode effort needs an explicit provider/model known to r-orch. Allowed: none. Clear it with `--effort default`.",
            ),
            (
                "shell",
                "r-orch does not accept effort `xhigh` for adapter `shell` with model `<unset>`: this adapter exposes no generic effort setting (evidence-limited; a native model slug is kept as written). Allowed: none. Clear it with `--effort default`.",
            ),
        ] {
            let result = report(
                &events,
                "run_test",
                "agt_test",
                adapter,
                &config(None, Some(Xhigh)),
            )
            .map_err(super::super::StartError::from);
            let error = result.expect_err("pre-start refuses the table rejection");
            assert!(matches!(
                error,
                super::super::StartError::Process(orch_core::Error::Adapter(_))
            ));
            assert_eq!(error.to_string(), message);
        }
        assert!(seen.lock().expect("event capture").is_empty());
    }
}
