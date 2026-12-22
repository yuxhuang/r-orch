//! Nullable run usage for storage v2 (spec R86 and R87).
//!
//! This deliberately does not convert `TokenUsage`: its legacy extractors
//! replace absent counters with zero. Read the original JSON instead. The
//! raw-output entry point must run before an adapter drops lifecycle records;
//! the event entry point can recover only metadata retained in `AgentEvent`.
//!
//! The record lives here, not in `orch-infra`, because the orchestrator's
//! collector observes through `orch-core` types only (the crate-graph check
//! limits which engine files may name `orch_infra`).

use crate::adapter::{AdapterTestResult, AgentEvent, AgentEventKind};
use serde_json::Value;
use std::sync::{Arc, Mutex, MutexGuard};

/// Values for the seven nullable usage columns of a run, independent of outcome.
/// Counts fit SQLite's signed INTEGER without rounding or saturation.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RunUsage {
    pub tokens_input: Option<i64>,
    pub tokens_output: Option<i64>,
    pub tokens_reasoning: Option<i64>,
    pub tokens_cache_read: Option<i64>,
    pub tokens_cache_write: Option<i64>,
    pub model: Option<String>,
    pub adapter_version: Option<String>,
}

impl RunUsage {
    /// The keys Codex reports a cache write under, first valid wins. The native
    /// count is last, so it only fills a count no alias supplies.
    pub const CODEX_CACHE_WRITE_KEYS: [&'static str; 3] = [
        "cache_creation_input_tokens",
        "cacheWriteTokens",
        "cache_write_input_tokens",
    ];

    /// The count a `usage` object gives under each of [`Self::CODEX_CACHE_WRITE_KEYS`],
    /// validated as every other count is: absent, negative, fractional,
    /// non-numeric and overflowing values are `None`, and zero is a count. The
    /// first `Some` is what `observe_source` records. Reads the object in place.
    pub fn codex_cache_write_counts(usage: &Value) -> [Option<i64>; 3] {
        Self::CODEX_CACHE_WRITE_KEYS.map(|key| count(usage.get(key)?))
    }

    /// Seed metadata from the prepared config and an already cached version
    /// probe. A failed probe may still supply a version; neither failure nor
    /// missing metadata changes the run's outcome. This performs no I/O.
    pub fn new(requested_model: Option<&str>, probe: Option<&AdapterTestResult>) -> Self {
        Self {
            model: metadata_text(requested_model),
            adapter_version: metadata_text(probe.and_then(|probe| probe.version.as_deref())),
            ..Self::default()
        }
    }

    /// Fill the CLI version from a cached probe when no version is known yet.
    /// A version already held is never replaced, and a probe without one
    /// changes nothing. This performs no I/O.
    pub fn fill_adapter_version(&mut self, probe: Option<&AdapterTestResult>) {
        if self.adapter_version.is_none() {
            self.adapter_version = metadata_text(probe.and_then(|probe| probe.version.as_deref()));
        }
    }

    /// Observe a decoded CLI record before legacy parsing drops information.
    ///
    /// Each supplied, valid counter replaces its previous observation, including
    /// explicit zero. Missing/invalid fields leave previous observations intact.
    /// Reports are snapshots, never added together: replaying one is idempotent.
    /// No success check is made, so error and aborted records retain usage too.
    /// Only known metadata carriers are inspected, never tool inputs or text.
    pub fn observe_output(&mut self, adapter: &str, output: &Value) {
        let kind = output.get("type").and_then(Value::as_str);
        let source = match (adapter, kind) {
            ("claude" | "cursor", Some("assistant")) => {
                output.get("message").unwrap_or(&Value::Null)
            }
            ("claude" | "cursor", Some("system" | "result" | "error"))
            | (
                "codex",
                Some(
                    "thread.started" | "turn.started" | "turn.completed" | "turn.failed" | "error",
                ),
            )
            | ("grok", Some("end" | "error")) => output,
            ("opencode", Some("step_start" | "step_finish")) => {
                output.get("part").unwrap_or(&Value::Null)
            }
            ("pi", Some("agent_end")) => output
                .get("messages")
                .and_then(Value::as_array)
                .and_then(|messages| {
                    messages.iter().rev().find(|message| {
                        message.get("role").and_then(Value::as_str) == Some("assistant")
                    })
                })
                .unwrap_or(&Value::Null),
            // Native Pi repeats the assistant snapshot on message_end and
            // turn_end. Read the same source as agent_end; replacement below
            // keeps repeated reports idempotent without adding their counters.
            ("pi", Some("message_end" | "turn_end")) => output
                .get("message")
                .filter(|message| message.get("role").and_then(Value::as_str) == Some("assistant"))
                .unwrap_or(output),
            ("pi", Some("response")) => output,
            _ => return,
        };
        self.observe_source(adapter, source);
        // Some wrappers report the model outside the part/message. The more
        // specific source wins when both are present.
        if reported_model(adapter, source.get("model").and_then(Value::as_str)).is_none()
            && let Some(model) =
                reported_model(adapter, output.get("model").and_then(Value::as_str))
        {
            self.model = Some(model);
        }
    }

    /// Observe metadata that survived the adapter's event conversion. Never use
    /// `event.tokens` as a fallback: it cannot distinguish unknown from zero.
    pub fn observe_event(&mut self, adapter: &str, event: &AgentEvent) {
        if matches!(
            event.kind,
            AgentEventKind::Command | AgentEventKind::FileChange | AgentEventKind::ToolCall
        ) {
            return;
        }
        let source = match adapter {
            "codex" | "pi" | "grok" => event.data.get("raw").unwrap_or(&event.data),
            _ => &event.data,
        };
        // OpenCode emits the part itself, without the outer event type.
        if adapter == "opencode"
            && matches!(event.kind, AgentEventKind::Done | AgentEventKind::Error)
        {
            self.observe_source(adapter, source);
        } else if matches!(adapter, "claude" | "cursor")
            && event.kind == AgentEventKind::Output
            && source.get("role").and_then(Value::as_str) == Some("assistant")
        {
            // These adapters emit the message itself for assistant records.
            self.observe_source(adapter, source);
        } else {
            self.observe_output(adapter, source);
        }
    }

    fn observe_source(&mut self, adapter: &str, source: &Value) {
        if let Some(model) = reported_model(adapter, source.get("model").and_then(Value::as_str)) {
            self.model = Some(model);
        }
        let usage = match adapter {
            "opencode" => source.get("tokens"),
            "claude" => source
                .get("usage")
                .or_else(|| source.get("stats")?.get("usage")),
            _ => source.get("usage"),
        };
        let Some(usage) = usage.filter(|usage| usage.is_object()) else {
            return;
        };
        let aliases: [&[&str]; 5] = match adapter {
            "pi" => [
                &["input", "input_tokens"],
                &["output", "output_tokens"],
                &["reasoning", "reasoning_tokens"],
                &["cacheRead", "cache_read", "cache_read_input_tokens"],
                &["cacheWrite", "cache_write", "cache_creation_input_tokens"],
            ],
            "opencode" => [&["input"], &["output"], &["reasoning"], &[], &[]],
            // Codex includes cached input in input_tokens and reasoning output
            // in output_tokens. Keep these detail counters as reported; never
            // add them to, or subtract them from, the input/output totals.
            // `cache_write_input_tokens` is the native cache-write count. It is
            // the last alias, so it never displaces a count an earlier alias
            // already supplies.
            "codex" => [
                &["input_tokens", "inputTokens"],
                &["output_tokens", "outputTokens"],
                &[
                    "reasoning_output_tokens",
                    "reasoning_tokens",
                    "reasoningTokens",
                ],
                &[
                    "cached_input_tokens",
                    "cache_read_input_tokens",
                    "cacheReadTokens",
                ],
                &Self::CODEX_CACHE_WRITE_KEYS,
            ],
            _ => [
                &["input_tokens", "inputTokens"],
                &["output_tokens", "outputTokens"],
                &["reasoning_tokens", "reasoningTokens"],
                &["cache_read_input_tokens", "cacheReadTokens"],
                &["cache_creation_input_tokens", "cacheWriteTokens"],
            ],
        };
        for (destination, keys) in [
            &mut self.tokens_input,
            &mut self.tokens_output,
            &mut self.tokens_reasoning,
            &mut self.tokens_cache_read,
            &mut self.tokens_cache_write,
        ]
        .into_iter()
        .zip(aliases)
        {
            if let Some(count) = keys.iter().find_map(|key| count(usage.get(*key)?)) {
                *destination = Some(count);
            }
        }
        if adapter == "opencode"
            && let Some(cache) = usage.get("cache")
        {
            if let Some(read) = cache.get("read").and_then(count) {
                self.tokens_cache_read = Some(read);
            }
            if let Some(write) = cache.get("write").and_then(count) {
                self.tokens_cache_write = Some(write);
            }
        }
    }
}

/// Usage an adapter read from records it does not turn into events
/// (TRAITS-FROZEN Amendment 6, ADR 0033). The engine makes one per observed
/// local run and binds it to the adapter's kind, so an adapter cannot label its
/// records as another's. Clones share one pending delta, which holds only the
/// latest valid value of each counter and of the model: memory is constant for
/// the run, and nothing raw or textual is kept.
///
/// This is not an event. It is never persisted, published, forwarded,
/// timestamped or counted as activity, and draining it grants no authority.
#[derive(Clone)]
pub struct UsageFeed {
    kind: &'static str,
    pending: Arc<Mutex<RunUsage>>,
}

impl std::fmt::Debug for UsageFeed {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("UsageFeed")
            .field("kind", &self.kind)
            .finish_non_exhaustive()
    }
}

impl UsageFeed {
    pub fn new(kind: &'static str) -> Self {
        Self {
            kind,
            pending: Arc::default(),
        }
    }

    /// Adapter side: fold a decoded record the adapter did not turn into an
    /// event, with the same validation as [`RunUsage::observe_output`]. Pass the
    /// original top-level record, never a nested item or an emitted event's
    /// `raw`. Later valid values replace earlier ones; a zero is a value.
    pub fn observe_dropped(&self, record: &Value) {
        self.lock().observe_output(self.kind, record);
    }

    /// Collector side: apply each field the delta supplies to `usage`, then
    /// clear the delta. Fields it does not supply, and the CLI version, are left
    /// as they are.
    pub fn drain_into(&self, usage: &mut RunUsage) {
        let delta = std::mem::take(&mut *self.lock());
        let RunUsage {
            tokens_input,
            tokens_output,
            tokens_reasoning,
            tokens_cache_read,
            tokens_cache_write,
            model,
            adapter_version: _,
        } = delta;
        for (destination, supplied) in [
            (&mut usage.tokens_input, tokens_input),
            (&mut usage.tokens_output, tokens_output),
            (&mut usage.tokens_reasoning, tokens_reasoning),
            (&mut usage.tokens_cache_read, tokens_cache_read),
            (&mut usage.tokens_cache_write, tokens_cache_write),
        ] {
            if supplied.is_some() {
                *destination = supplied;
            }
        }
        if model.is_some() {
            usage.model = model;
        }
    }

    /// A panic while holding the lock cannot leave a half-applied fold: each
    /// field is a whole replacement, so a poisoned delta is still usable.
    fn lock(&self) -> MutexGuard<'_, RunUsage> {
        self.pending.lock().unwrap_or_else(|e| e.into_inner())
    }
}

/// Receives a run's usage once its event stream has ended, whatever the
/// outcome: success, failure, cancellation or shutdown. Storage-independent:
/// the durable run finish (spec R36) replaces this as the consumer.
pub trait RunUsageObserver: Send + Sync {
    fn run_usage_observed(&self, run_id: &str, usage: &RunUsage);
}

fn count(value: &Value) -> Option<i64> {
    value.as_u64().and_then(|count| i64::try_from(count).ok())
}

/// The model identity a CLI reports in its output. It is metadata text, and
/// Codex also treats any `char::is_control` character as malformed, as its
/// adapter's duplicate-error observation does, so the raw and the event entry
/// points agree on which reports carry a model. A malformed identity is unknown:
/// it never replaces a known one and is never cleaned up into a different one.
/// Every other adapter's text is kept byte for byte.
fn reported_model(adapter: &str, text: Option<&str>) -> Option<String> {
    metadata_text(text.filter(|text| adapter != "codex" || !text.chars().any(char::is_control)))
}

fn metadata_text(text: Option<&str>) -> Option<String> {
    // Storage v2's inline-text ceiling. Oversized or blank metadata is unknown;
    // never truncate a model identity into a different identity.
    text.filter(|text| text.len() <= 64 * 1024 && !text.trim().is_empty())
        .map(str::to_owned)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn counters(usage: &RunUsage) -> [Option<i64>; 5] {
        [
            usage.tokens_input,
            usage.tokens_output,
            usage.tokens_reasoning,
            usage.tokens_cache_read,
            usage.tokens_cache_write,
        ]
    }

    fn observed(adapter: &str, output: Value) -> RunUsage {
        let mut usage = RunUsage::default();
        usage.observe_output(adapter, &output);
        usage
    }

    #[test]
    fn absent_metadata_is_unknown_in_all_seven_columns() {
        assert_eq!(RunUsage::new(None, None), RunUsage::default());
    }

    #[test]
    fn failed_probe_retains_supplied_version_and_requested_model() {
        let probe = AdapterTestResult {
            ok: false,
            version: Some("synthetic-cli 1.2.3".into()),
            ..Default::default()
        };
        let usage = RunUsage::new(Some("opaque/model#variant"), Some(&probe));
        assert_eq!(
            (usage.model.as_deref(), usage.adapter_version.as_deref()),
            (Some("opaque/model#variant"), Some("synthetic-cli 1.2.3"))
        );
    }

    #[test]
    fn failed_probe_without_version_keeps_unknown_and_does_not_fail() {
        let probe = AdapterTestResult {
            ok: false,
            error: Some("unavailable".into()),
            ..Default::default()
        };
        assert_eq!(RunUsage::new(None, Some(&probe)), RunUsage::default());
    }

    #[test]
    fn a_late_probe_fills_only_an_unknown_version() {
        let probe = |version: Option<&str>| AdapterTestResult {
            ok: version.is_some(),
            version: version.map(str::to_owned),
            ..Default::default()
        };
        let mut usage = RunUsage::default();
        usage.fill_adapter_version(Some(&probe(None)));
        assert_eq!(usage.adapter_version, None);
        usage.fill_adapter_version(Some(&probe(Some("cli 2"))));
        assert_eq!(usage.adapter_version.as_deref(), Some("cli 2"));
        usage.fill_adapter_version(Some(&probe(Some("cli 3"))));
        assert_eq!(usage.adapter_version.as_deref(), Some("cli 2"));
        usage.fill_adapter_version(None);
        assert_eq!(usage.adapter_version.as_deref(), Some("cli 2"));
    }

    #[test]
    fn partial_report_does_not_invent_missing_counters() {
        let usage = observed(
            "claude",
            json!({"type":"result", "usage":{"output_tokens":9}}),
        );
        assert_eq!(counters(&usage), [None, Some(9), None, None, None]);
    }

    #[test]
    fn explicit_zero_survives_for_every_counter() {
        let usage = observed(
            "codex",
            json!({"type":"turn.failed", "usage":{
                "input_tokens":0, "output_tokens":0, "reasoning_tokens":0,
                "cache_read_input_tokens":0, "cache_creation_input_tokens":0
            }}),
        );
        assert_eq!(counters(&usage), [Some(0); 5]);
    }

    #[test]
    fn codex_native_counters_preserve_overlap_and_snapshot_semantics() {
        // Cached input is included in input, and reasoning output in output.
        // Neither the subtotals nor a provider total change the reported totals.
        let output = json!({"type":"turn.completed", "usage":{
            "input_tokens":100, "cached_input_tokens":60,
            "output_tokens":20, "reasoning_output_tokens":7, "total_tokens":120
        }});
        let mut usage = observed("codex", output.clone());
        let expected = [Some(100), Some(20), Some(7), Some(60), None];
        assert_eq!(counters(&usage), expected);
        usage.observe_output("codex", &output);
        assert_eq!(counters(&usage), expected);
        usage.observe_output("codex", &json!({"type":"turn.failed", "usage":{}}));
        assert_eq!(counters(&usage), expected);
        usage.observe_output(
            "codex",
            &json!({"type":"turn.failed", "usage":{
                "cached_input_tokens":0, "reasoning_output_tokens":0
            }}),
        );
        assert_eq!(
            counters(&usage),
            [Some(100), Some(20), Some(0), Some(0), None]
        );
    }

    #[test]
    fn codex_native_zero_and_absence_are_distinct_without_input_or_output() {
        for kind in ["turn.completed", "turn.failed", "error"] {
            assert_eq!(
                counters(&observed(
                    "codex",
                    json!({"type":kind, "usage":{
                        "cached_input_tokens":0, "reasoning_output_tokens":0
                    }})
                )),
                [None, None, Some(0), Some(0), None]
            );
            assert_eq!(
                counters(&observed("codex", json!({"type":kind, "usage":{}}))),
                [None; 5]
            );
        }
    }

    #[test]
    fn codex_native_counters_validate_signed_integer_range() {
        for value in [
            json!(null),
            json!(-1),
            json!(1.5),
            json!(1.0),
            json!("3"),
            json!(true),
            json!(u64::MAX),
        ] {
            assert_eq!(
                counters(&observed(
                    "codex",
                    json!({"type":"turn.completed", "usage":{
                        "cached_input_tokens":value, "reasoning_output_tokens":value
                    }})
                )),
                [None; 5],
                "{value}"
            );
        }
        assert_eq!(
            counters(&observed(
                "codex",
                json!({"type":"turn.completed", "usage":{
                    "cached_input_tokens":i64::MAX, "reasoning_output_tokens":i64::MAX
                }})
            )),
            [None, None, Some(i64::MAX), Some(i64::MAX), None]
        );
    }

    #[test]
    fn codex_native_aliases_take_first_valid_value_and_are_adapter_specific() {
        let output = json!({"type":"turn.completed", "usage":{
            "cached_input_tokens":0, "cache_read_input_tokens":9, "cacheReadTokens":10,
            "reasoning_output_tokens":0, "reasoning_tokens":8, "reasoningTokens":11
        }});
        assert_eq!(
            counters(&observed("codex", output)),
            [None, None, Some(0), Some(0), None]
        );
        let usage = json!({"cached_input_tokens":null, "cache_read_input_tokens":9,
            "reasoning_output_tokens":-1, "reasoningTokens":8});
        assert_eq!(
            counters(&observed(
                "codex",
                json!({"type":"turn.completed", "usage":usage})
            )),
            [None, None, Some(8), Some(9), None]
        );
        for adapter in ["claude", "cursor", "grok"] {
            let kind = if adapter == "grok" { "end" } else { "result" };
            assert_eq!(
                counters(&observed(
                    adapter,
                    json!({"type":kind, "usage":{
                        "cached_input_tokens":6, "reasoning_output_tokens":4
                    }})
                )),
                [None; 5],
                "{adapter}"
            );
        }
    }

    #[test]
    fn codex_native_cache_write_maps_on_every_record_kind_and_keeps_zero_distinct() {
        for kind in ["turn.completed", "turn.failed", "error"] {
            for (usage, expected) in [
                (json!({"cache_write_input_tokens":60}), Some(60)),
                (json!({"cache_write_input_tokens":0}), Some(0)),
                (json!({"cache_write_input_tokens":i64::MAX}), Some(i64::MAX)),
                (json!({"input_tokens":5}), None),
                (json!({}), None),
            ] {
                let seen = observed("codex", json!({"type":kind, "usage":usage}));
                assert_eq!(seen.tokens_cache_write, expected, "{kind} {usage}");
                // Unrelated counters are never filled from, or changed by, the native count.
                assert_eq!(seen.tokens_cache_read, None, "{kind} {usage}");
            }
        }
    }

    #[test]
    fn codex_native_cache_write_rejects_invalid_and_overflowing_values() {
        for value in [
            json!(null),
            json!(-1),
            json!(1.5),
            json!(1.0),
            json!("3"),
            json!(true),
            json!(u64::MAX),
            json!(i64::MAX as u64 + 1),
        ] {
            let seen = observed(
                "codex",
                json!({"type":"turn.completed", "usage":{"cache_write_input_tokens":value}}),
            );
            assert_eq!(counters(&seen), [None; 5], "{value}");
        }
    }

    #[test]
    fn codex_native_cache_write_is_the_last_alias_and_replaces_as_a_snapshot() {
        let usage = |fields: Value| json!({"type":"turn.completed", "usage":fields});
        // Existing aliases keep precedence, whatever the native value is.
        assert_eq!(
            observed(
                "codex",
                usage(
                    json!({"cache_creation_input_tokens":3, "cacheWriteTokens":5,
                    "cache_write_input_tokens":4})
                )
            )
            .tokens_cache_write,
            Some(3)
        );
        assert_eq!(
            observed(
                "codex",
                usage(json!({"cache_creation_input_tokens":0, "cache_write_input_tokens":4}))
            )
            .tokens_cache_write,
            Some(0)
        );
        assert_eq!(
            observed(
                "codex",
                usage(json!({"cacheWriteTokens":5, "cache_write_input_tokens":4}))
            )
            .tokens_cache_write,
            Some(5)
        );
        // An invalid higher-precedence alias falls through, as for every other counter.
        assert_eq!(
            observed(
                "codex",
                usage(
                    json!({"cache_creation_input_tokens":-1, "cacheWriteTokens":null,
                    "cache_write_input_tokens":4})
                )
            )
            .tokens_cache_write,
            Some(4)
        );
        // Replay is idempotent, a later report replaces it (zero included), and a
        // report without the counter leaves the observation alone.
        let mut seen = observed("codex", usage(json!({"cache_write_input_tokens":60})));
        seen.observe_output("codex", &usage(json!({"cache_write_input_tokens":60})));
        assert_eq!(seen.tokens_cache_write, Some(60));
        seen.observe_output("codex", &usage(json!({"output_tokens":1})));
        assert_eq!(seen.tokens_cache_write, Some(60));
        seen.observe_output("codex", &usage(json!({"cache_write_input_tokens":"bad"})));
        assert_eq!(seen.tokens_cache_write, Some(60));
        seen.observe_output("codex", &usage(json!({"cache_write_input_tokens":0})));
        assert_eq!(seen.tokens_cache_write, Some(0));
    }

    #[test]
    fn codex_cache_write_counts_validate_each_key_on_its_own() {
        let big = i64::MAX as u64 + 1;
        // (usage, count under creation, camel and native): a malformed key
        // never takes a neighbour's count, and never becomes zero.
        for (usage, expected) in [
            (json!({}), [None, None, None]),
            (json!(null), [None, None, None]),
            (json!([3]), [None, None, None]),
            (
                json!({"cache_creation_input_tokens":3, "cache_write_input_tokens":4}),
                [Some(3), None, Some(4)],
            ),
            (
                json!({"cache_creation_input_tokens":3, "cacheWriteTokens":5,
                    "cache_write_input_tokens":4}),
                [Some(3), Some(5), Some(4)],
            ),
            (
                json!({"cache_creation_input_tokens":0, "cacheWriteTokens":0,
                    "cache_write_input_tokens":0}),
                [Some(0), Some(0), Some(0)],
            ),
            (
                json!({"cache_creation_input_tokens":"bad", "cacheWriteTokens":6}),
                [None, Some(6), None],
            ),
            (
                json!({"cache_creation_input_tokens":-1, "cacheWriteTokens":1.5,
                    "cache_write_input_tokens":4}),
                [None, None, Some(4)],
            ),
            (
                json!({"cache_creation_input_tokens":null, "cacheWriteTokens":true,
                    "cache_write_input_tokens":big}),
                [None, None, None],
            ),
            (
                json!({"cache_creation_input_tokens":big, "cacheWriteTokens":7,
                    "cache_write_input_tokens":-4}),
                [None, Some(7), None],
            ),
        ] {
            let counts = RunUsage::codex_cache_write_counts(&usage);
            assert_eq!(counts, expected, "{usage}");
            // The first valid count is the one `observe_source` records.
            let seen = observed("codex", json!({"type":"turn.failed", "usage":usage}));
            assert_eq!(
                seen.tokens_cache_write,
                counts.into_iter().flatten().next(),
                "{usage}"
            );
        }
    }

    #[test]
    fn codex_native_cache_write_leaves_other_counters_and_adapters_alone() {
        let seen = observed(
            "codex",
            json!({"type":"turn.completed", "usage":{
                "input_tokens":100, "cached_input_tokens":40, "cache_write_input_tokens":60,
                "output_tokens":10, "reasoning_output_tokens":5, "total_tokens":999
            }}),
        );
        assert_eq!(
            counters(&seen),
            [Some(100), Some(10), Some(5), Some(40), Some(60)]
        );
        for adapter in ["claude", "cursor", "grok", "pi"] {
            let kind = match adapter {
                "grok" => "end",
                "pi" => "response",
                _ => "result",
            };
            assert_eq!(
                counters(&observed(
                    adapter,
                    json!({"type":kind, "usage":{"cache_write_input_tokens":6}})
                )),
                [None; 5],
                "{adapter}"
            );
        }
        let opencode = observed(
            "opencode",
            json!({"type":"step_finish", "part":{"tokens":{"cache_write_input_tokens":6}}}),
        );
        assert_eq!(counters(&opencode), [None; 5]);
    }

    #[test]
    fn cli_model_overrides_requested_model_even_on_failure() {
        let mut usage = RunUsage::new(Some("requested"), Some(&AdapterTestResult::ok("cli 7")));
        usage.observe_output(
            "codex",
            &json!({"type":"turn.failed", "model":"reported", "usage":{"input_tokens":7}}),
        );
        assert_eq!(
            usage,
            RunUsage {
                tokens_input: Some(7),
                model: Some("reported".into()),
                adapter_version: Some("cli 7".into()),
                ..Default::default()
            }
        );
    }

    #[test]
    fn null_and_malformed_usage_remain_unknown() {
        for value in [
            Value::Null,
            json!({}),
            json!([]),
            json!("usage"),
            json!(true),
        ] {
            assert_eq!(
                observed("claude", json!({"type":"result", "usage":value})),
                RunUsage::default()
            );
        }
    }

    #[test]
    fn invalid_numbers_are_never_coerced_into_zero_or_rounded() {
        for value in [
            json!(-1),
            json!(1.5),
            json!(1.0),
            json!("3"),
            json!(true),
            json!(u64::MAX),
        ] {
            assert_eq!(
                observed(
                    "codex",
                    json!({"type":"turn.completed", "usage":{
                        "input_tokens":value, "output_tokens":value, "reasoning_tokens":value,
                        "cache_read_input_tokens":value, "cache_creation_input_tokens":value
                    }})
                ),
                RunUsage::default(),
                "{value}"
            );
        }
    }

    #[test]
    fn sqlite_integer_maximum_is_preserved_exactly() {
        let usage = observed(
            "codex",
            json!({"type":"turn.completed", "usage":{"input_tokens":i64::MAX}}),
        );
        assert_eq!(usage.tokens_input, Some(i64::MAX));
    }

    #[test]
    fn aliases_use_first_valid_value_and_zero_wins() {
        let usage = observed(
            "cursor",
            json!({"type":"result", "usage":{
                "input_tokens":0, "inputTokens":9, "output_tokens":"invalid", "outputTokens":3,
                "reasoningTokens":4, "cacheReadTokens":5, "cacheWriteTokens":6
            }}),
        );
        assert_eq!(
            counters(&usage),
            [Some(0), Some(3), Some(4), Some(5), Some(6)]
        );
    }

    #[test]
    fn stats_fallback_is_claude_only_and_direct_usage_takes_precedence() {
        let output = json!({"type":"result", "stats":{"usage":{"input_tokens":8}}});
        assert_eq!(observed("claude", output.clone()).tokens_input, Some(8));
        assert_eq!(observed("cursor", output.clone()).tokens_input, None);
        let mut direct = output;
        direct["usage"] = Value::Null;
        assert_eq!(observed("claude", direct).tokens_input, None);
    }

    #[test]
    fn pi_native_lifecycle_extracts_assistant_counters_and_model() {
        for kind in ["message_end", "turn_end"] {
            let usage = observed(
                "pi",
                json!({"type":kind, "model":"wrapper", "usage":{"input":99},
                    "message":{"role":"assistant", "model":"native", "stopReason":"aborted",
                        "usage":{"input":17, "output":0, "reasoning":2, "cacheRead":4, "cacheWrite":0}}
                }),
            );
            assert_eq!(
                counters(&usage),
                [Some(17), Some(0), Some(2), Some(4), Some(0)]
            );
            assert_eq!(usage.model.as_deref(), Some("native"));
        }
    }

    #[test]
    fn pi_native_lifecycle_with_assistant_but_no_usage_ignores_wrapper_counters() {
        for kind in ["message_end", "turn_end"] {
            let usage = observed(
                "pi",
                json!({"type":kind, "usage":{"input":5, "output":1, "reasoning":2,
                    "cacheRead":3, "cacheWrite":4}, "message":{"role":"assistant"}}),
            );
            assert_eq!(counters(&usage), [None; 5], "{kind}");
        }
    }

    #[test]
    fn pi_native_lifecycle_keeps_unknown_separate_from_zero_and_validates_counts() {
        for kind in ["message_end", "turn_end"] {
            for value in [
                json!(null),
                json!(-1),
                json!(1.5),
                json!(1.0),
                json!("3"),
                json!(true),
                json!(u64::MAX),
            ] {
                let usage = observed(
                    "pi",
                    json!({"type":kind, "message":{"role":"assistant",
                    "usage":{"input":value, "output":value, "reasoning":value,
                        "cacheRead":value, "cacheWrite":value}}}),
                );
                assert_eq!(counters(&usage), [None; 5], "{kind}: {value}");
            }
            for (fields, expected) in [
                (json!({}), [None; 5]),
                (
                    json!({"input":0, "output":0, "reasoning":0, "cacheRead":0, "cacheWrite":0}),
                    [Some(0); 5],
                ),
                (
                    json!({"input":i64::MAX}),
                    [Some(i64::MAX), None, None, None, None],
                ),
                (
                    json!({"input":null, "input_tokens":7, "output_tokens":0,
                    "cache_read_input_tokens":4, "cache_creation_input_tokens":0}),
                    [Some(7), Some(0), None, Some(4), Some(0)],
                ),
            ] {
                let usage = observed(
                    "pi",
                    json!({"type":kind, "message":{"role":"assistant", "usage":fields}}),
                );
                assert_eq!(counters(&usage), expected, "{kind}: {fields}");
            }
        }
    }

    #[test]
    fn pi_native_assistant_snapshots_are_idempotent_across_lifecycle_carriers() {
        let message = json!({"role":"assistant", "timestamp":123, "model":"native",
            "usage":{"input":17, "output":0, "cacheRead":4}});
        let mut usage = RunUsage::default();
        for kind in ["message_end", "turn_end", "message_end"] {
            let output = json!({"type":kind, "message":message});
            usage.observe_output("pi", &output);
            // A raw tap and the event path may both observe the same report.
            usage.observe_event(
                "pi",
                &AgentEvent::new(
                    AgentEventKind::Output,
                    "synthetic",
                    json!({"text":"", "raw":output}),
                ),
            );
            assert_eq!(counters(&usage), [Some(17), Some(0), None, Some(4), None]);
        }
        usage.observe_output("pi", &json!({"type":"agent_end", "messages":[message]}));
        assert_eq!(counters(&usage), [Some(17), Some(0), None, Some(4), None]);
        // Keep the established latest-snapshot rule. Cross-message totals are
        // a separate policy; an earlier assistant must not be added again.
        usage.observe_output(
            "pi",
            &json!({"type":"turn_end", "message":{"role":"assistant",
            "usage":{"input":0}}}),
        );
        assert_eq!(counters(&usage), [Some(0), Some(0), None, Some(4), None]);
    }

    #[test]
    fn pi_native_lifecycle_ignores_non_assistant_and_nested_tool_metadata() {
        for kind in ["message_end", "turn_end"] {
            for role in [json!("user"), json!("toolResult"), json!(null)] {
                assert_eq!(
                    observed(
                        "pi",
                        json!({"type":kind, "message":{"role":role,
                    "model":"spoof", "usage":{"input":999}}})
                    ),
                    RunUsage::default()
                );
            }
            assert_eq!(
                observed(
                    "pi",
                    json!({"type":kind, "message":{"role":"assistant",
                "content":[{"model":"spoof", "usage":{"input":999}}]}})
                ),
                RunUsage::default()
            );
        }
    }

    #[test]
    fn pi_native_lifecycle_uses_outer_model_only_when_native_model_is_unknown() {
        for model in [json!(null), json!("  "), json!("x".repeat(64 * 1024 + 1))] {
            let usage = observed(
                "pi",
                json!({"type":"message_end", "model":"outer",
                "message":{"role":"assistant", "model":model, "usage":{"output":0}}}),
            );
            assert_eq!(usage.model.as_deref(), Some("outer"));
            assert_eq!(counters(&usage), [None, Some(0), None, None, None]);
        }
    }

    #[test]
    fn pi_last_assistant_failure_preserves_zero_and_ignores_tool_usage() {
        let usage = observed(
            "pi",
            json!({"type":"agent_end", "messages":[
                {"role":"assistant", "usage":{"input":99}},
                {"role":"assistant", "model":"actual", "stopReason":"aborted", "usage":{
                    "input":0, "output_tokens":4, "reasoning":2, "cacheRead":0, "cache_write":5}},
                {"role":"toolResult", "model":"wrong", "usage":{"input":999}}
            ]}),
        );
        assert_eq!(
            usage,
            RunUsage {
                tokens_input: Some(0),
                tokens_output: Some(4),
                tokens_reasoning: Some(2),
                tokens_cache_read: Some(0),
                tokens_cache_write: Some(5),
                model: Some("actual".into()),
                ..Default::default()
            }
        );
    }

    #[test]
    fn pi_passive_all_zero_report_is_preserved_before_legacy_parser_drops_it() {
        let usage = observed(
            "pi",
            json!({"type":"message_end", "usage":{"input":0, "output":0}}),
        );
        assert_eq!(counters(&usage), [Some(0), Some(0), None, None, None]);
    }

    #[test]
    fn pi_legacy_response_reads_top_level_counters() {
        let usage = observed(
            "pi",
            json!({"type":"response", "usage":{"input":17, "output":6, "reasoning":2,
                "cacheRead":4, "cacheWrite":3}}),
        );
        assert_eq!(
            counters(&usage),
            [Some(17), Some(6), Some(2), Some(4), Some(3)]
        );
    }

    #[test]
    fn pi_legacy_response_preserves_explicit_zero_counters() {
        let usage = observed(
            "pi",
            json!({"type":"response", "usage":{"input":0, "output":0, "reasoning":0,
                "cacheRead":0, "cacheWrite":0}}),
        );
        assert_eq!(counters(&usage), [Some(0); 5]);
    }

    #[test]
    fn pi_legacy_response_without_usage_leaves_counters_unknown() {
        let usage = observed("pi", json!({"type":"response"}));
        assert_eq!(counters(&usage), [None; 5]);
    }

    #[test]
    fn opencode_error_retains_all_supplied_counters() {
        let usage = observed(
            "opencode",
            json!({"type":"step_finish", "part":{
                "reason":"error", "tokens":{"input":2, "output":3, "reasoning":0, "cache":{"read":4, "write":5}}
            }}),
        );
        assert_eq!(
            counters(&usage),
            [Some(2), Some(3), Some(0), Some(4), Some(5)]
        );
    }

    #[test]
    fn replaying_a_snapshot_does_not_double_count_and_zero_replaces_old_count() {
        let output = json!({"type":"turn.completed", "usage":{"input_tokens":9}});
        let mut usage = observed("codex", output.clone());
        usage.observe_output("codex", &output);
        assert_eq!(usage.tokens_input, Some(9));
        usage.observe_output(
            "codex",
            &json!({"type":"turn.failed", "usage":{"input_tokens":0}}),
        );
        assert_eq!(usage.tokens_input, Some(0));
    }

    #[test]
    fn absent_later_metadata_does_not_erase_known_values() {
        let mut usage = RunUsage::new(Some("requested"), Some(&AdapterTestResult::ok("cli 1")));
        usage.observe_output(
            "codex",
            &json!({"type":"turn.failed", "usage":{"input_tokens":4}}),
        );
        let previous = usage.clone();
        usage.observe_output("codex", &json!({"type":"error", "model":null}));
        assert_eq!(usage, previous);
    }

    #[test]
    fn plain_text_adapters_and_unknown_kinds_never_interpret_json_as_usage() {
        for adapter in ["shell", "antigravity", "custom"] {
            assert_eq!(
                observed(
                    adapter,
                    json!({"type":"result", "model":"spoof", "usage":{"input_tokens":9}})
                ),
                RunUsage::default()
            );
        }
    }

    #[test]
    fn tool_output_and_nested_raw_cannot_supply_metadata() {
        for adapter in ["claude", "cursor", "codex", "opencode", "pi", "grok"] {
            assert_eq!(
                observed(
                    adapter,
                    json!({"type":"tool_result", "model":"spoof", "usage":{"input_tokens":9},
                "raw":{"type":"result", "usage":{"input_tokens":99}}})
                ),
                RunUsage::default()
            );
        }
    }

    #[test]
    fn emitted_error_event_retains_raw_usage_but_legacy_tokens_are_not_a_fallback() {
        let event = AgentEvent::new(
            AgentEventKind::Error,
            "synthetic",
            json!({"message":"failed", "raw":{
                "type":"turn.failed", "usage":{"output_tokens":0}
            }}),
        )
        .with_tokens(orch_domain::create_token_usage(0, 0, None));
        let mut usage = RunUsage::default();
        usage.observe_event("codex", &event);
        assert_eq!(counters(&usage), [None, Some(0), None, None, None]);
    }

    #[test]
    fn lossy_legacy_tokens_alone_remain_unknown() {
        let event = AgentEvent::new(AgentEventKind::Done, "synthetic", json!({}))
            .with_tokens(orch_domain::create_token_usage(0, 0, None));
        let mut usage = RunUsage::default();
        usage.observe_event("codex", &event);
        assert_eq!(usage, RunUsage::default());
    }

    #[test]
    fn command_and_tool_call_events_are_never_metadata() {
        for kind in [
            AgentEventKind::Command,
            AgentEventKind::ToolCall,
            AgentEventKind::FileChange,
        ] {
            let event = AgentEvent::new(
                kind,
                "synthetic",
                json!({"raw":{"type":"result", "model":"spoof", "usage":{"input_tokens":9}}}),
            );
            let mut usage = RunUsage::default();
            usage.observe_event("claude", &event);
            assert_eq!(usage, RunUsage::default());
        }
    }

    #[test]
    fn emitted_assistant_and_opencode_part_shapes_keep_metadata() {
        let mut usage = RunUsage::default();
        usage.observe_event(
            "claude",
            &AgentEvent::new(
                AgentEventKind::Output,
                "synthetic",
                json!({"role":"assistant", "model":"reported"}),
            ),
        );
        usage.observe_event(
            "opencode",
            &AgentEvent::new(
                AgentEventKind::Error,
                "synthetic",
                json!({"type":"step-finish", "tokens":{"output":3}}),
            ),
        );
        assert_eq!(
            usage,
            RunUsage {
                model: Some("reported".into()),
                tokens_output: Some(3),
                ..Default::default()
            }
        );
    }

    #[test]
    fn opencode_emitted_part_does_not_require_a_redundant_type() {
        let event = AgentEvent::new(
            AgentEventKind::Error,
            "synthetic",
            json!({
                "reason":"error", "tokens":{"input":7}
            }),
        );
        let mut usage = RunUsage::default();
        usage.observe_event("opencode", &event);
        assert_eq!(counters(&usage), [Some(7), None, None, None, None]);
    }

    #[test]
    fn outer_model_is_used_when_a_message_model_is_blank() {
        let usage = observed(
            "pi",
            json!({"type":"agent_end", "model":"outer", "messages":[
                {"role":"assistant", "model":"   "}
            ]}),
        );
        assert_eq!(usage.model.as_deref(), Some("outer"));
    }

    #[test]
    fn blank_and_oversized_metadata_are_unknown_without_truncation() {
        let oversized = "x".repeat(64 * 1024 + 1);
        for text in ["", "  \n", oversized.as_str()] {
            assert_eq!(
                RunUsage::new(Some(text), Some(&AdapterTestResult::ok(text))),
                RunUsage::default()
            );
        }
        let exact = "x".repeat(64 * 1024);
        assert_eq!(
            RunUsage::new(Some(&exact), None).model.as_deref(),
            Some(exact.as_str())
        );
    }

    // Existing recorded sessions are held out from the hand-written edge cases
    // above. Expected values come from the source JSON, not legacy totals.
    #[test]
    fn existing_recorded_sessions_preserve_presence_and_values() {
        let cases = [
            (
                "claude",
                include_str!("../../../fixtures/adapters/claude/session.jsonl"),
                [Some(100), Some(50), None, Some(10), None],
            ),
            (
                "cursor",
                include_str!("../../../fixtures/adapters/cursor/session.jsonl"),
                [Some(50), Some(25), None, Some(10), Some(5)],
            ),
            (
                "codex",
                include_str!("../../../fixtures/adapters/codex/session.jsonl"),
                [Some(200), Some(80), None, None, None],
            ),
            (
                "opencode",
                include_str!("../../../fixtures/adapters/opencode/session.jsonl"),
                [Some(12416), Some(2), Some(0), None, None],
            ),
            (
                "pi",
                include_str!("../../../fixtures/adapters/pi/session.jsonl"),
                [Some(42), Some(17), Some(3), Some(5), Some(0)],
            ),
        ];
        for (adapter, recorded, expected) in cases {
            let mut usage = RunUsage::default();
            for line in recorded.lines() {
                usage.observe_output(adapter, &serde_json::from_str::<Value>(line).unwrap());
            }
            assert_eq!(counters(&usage), expected, "{adapter}");
        }
    }

    #[test]
    fn existing_emitted_event_fixtures_recover_the_same_nullable_counters() {
        let cases = [
            (
                "claude",
                include_str!("../../../fixtures/adapters/claude/session.expected.json"),
                [Some(100), Some(50), None, Some(10), None],
            ),
            (
                "cursor",
                include_str!("../../../fixtures/adapters/cursor/session.expected.json"),
                [Some(50), Some(25), None, Some(10), Some(5)],
            ),
            (
                "codex",
                include_str!("../../../fixtures/adapters/codex/session.expected.json"),
                [Some(200), Some(80), None, None, None],
            ),
            (
                "opencode",
                include_str!("../../../fixtures/adapters/opencode/session.expected.json"),
                [Some(12416), Some(2), Some(0), None, None],
            ),
            (
                "pi",
                include_str!("../../../fixtures/adapters/pi/session.expected.json"),
                [Some(42), Some(17), Some(3), Some(5), Some(0)],
            ),
        ];
        for (adapter, recorded, expected) in cases {
            let fixture: Value = serde_json::from_str(recorded).unwrap();
            let mut usage = RunUsage::default();
            for mut value in fixture["events"].as_array().unwrap().iter().cloned() {
                value["timestamp"] = json!("synthetic");
                usage.observe_event(
                    adapter,
                    &serde_json::from_value::<AgentEvent>(value).unwrap(),
                );
            }
            assert_eq!(counters(&usage), expected, "{adapter}");
        }
    }

    /// Model texts Codex's duplicate-error observation rejects: every
    /// `char::is_control` character, at the edges of both control ranges, alone
    /// and inside otherwise ordinary text. The C1 case sits inside text because
    /// U+0085 is also whitespace, so alone it is already blank.
    const CONTROL_MODELS: [&str; 8] = [
        "bad\u{1b}model",
        "\u{0}",
        "\u{1f}x",
        "\u{7f}",
        "a\u{85}b",
        "a\tb",
        "a\nb",
        "model\u{7}",
    ];

    fn codex_event(record: &Value) -> AgentEvent {
        let kind = match record["type"].as_str() {
            Some("turn.completed") => AgentEventKind::Done,
            Some("error" | "turn.failed") => AgentEventKind::Error,
            _ => AgentEventKind::Output,
        };
        AgentEvent::new(
            kind,
            "synthetic",
            json!({"message":"synthetic", "raw":record}),
        )
    }

    /// Observe `record` as the raw CLI line and as the emitted event; both
    /// entry points must agree.
    fn codex_both(mut usage: RunUsage, record: &Value) -> RunUsage {
        let mut event_usage = usage.clone();
        usage.observe_output("codex", record);
        event_usage.observe_event("codex", &codex_event(record));
        assert_eq!(usage, event_usage, "{record}");
        usage
    }

    #[test]
    fn codex_control_model_is_malformed_on_every_record_and_both_entry_points() {
        for kind in [
            "thread.started",
            "turn.started",
            "turn.completed",
            "turn.failed",
            "error",
        ] {
            for bad in CONTROL_MODELS {
                let record = json!({"type":kind, "model":bad, "usage":{"input_tokens":3}});
                let context = format!("{kind} {bad:?}");
                // Nothing known yet: malformed stays unknown, the counters survive.
                let first = codex_both(RunUsage::default(), &record);
                assert_eq!(first.model, None, "{context}");
                assert_eq!(first.tokens_input, Some(3), "{context}");
                // The requested model and a valid reported one are never overwritten.
                let requested = codex_both(RunUsage::new(Some("requested"), None), &record);
                assert_eq!(requested.model.as_deref(), Some("requested"), "{context}");
                let valid = json!({"type":kind, "model":"reported/model"});
                let kept = codex_both(codex_both(RunUsage::default(), &valid), &record);
                assert_eq!(kept.model.as_deref(), Some("reported/model"), "{context}");
                assert_eq!(kept.tokens_input, Some(3), "{context}");
            }
        }
    }

    #[test]
    fn codex_wrapper_model_fallback_cannot_bring_a_control_model_back() {
        // A malformed model is unknown, so the wrapper-level fallback runs for it
        // exactly as for a blank one. It must apply the same validation.
        for bad in CONTROL_MODELS {
            let record = json!({"type":"error", "model":bad});
            assert_eq!(observed("codex", record).model, None, "{bad:?}");
        }
        // Only Codex rejects the text: the fallback elsewhere takes it byte for byte.
        let usage = observed(
            "pi",
            json!({"type":"agent_end", "model":"outer\u{1b}", "messages":[
                {"role":"assistant", "model":"  "}
            ]}),
        );
        assert_eq!(usage.model.as_deref(), Some("outer\u{1b}"));
    }

    #[test]
    fn codex_valid_opaque_models_stay_byte_exact_and_blank_and_oversized_stay_unknown() {
        let exact = "x".repeat(64 * 1024);
        for model in [
            "  padded/model  ",
            "ünï/model#α",
            "non\u{a0}break",
            "line\u{2028}separator",
            "a b",
            exact.as_str(),
        ] {
            let record = json!({"type":"turn.failed", "model":model});
            let usage = codex_both(RunUsage::new(Some("requested"), None), &record);
            assert_eq!(usage.model.as_deref(), Some(model), "{model:?}");
        }
        let oversized = "x".repeat(64 * 1024 + 1);
        let oversized_control = format!("{}\u{1b}", "x".repeat(64 * 1024));
        for model in ["", "  \n", oversized.as_str(), oversized_control.as_str()] {
            let record = json!({"type":"error", "model":model});
            let usage = codex_both(RunUsage::new(Some("requested"), None), &record);
            assert_eq!(usage.model.as_deref(), Some("requested"));
        }
    }

    #[test]
    fn other_adapters_keep_a_control_model_byte_for_byte() {
        let bad = "model\u{1b}\tx";
        for (adapter, record) in [
            ("claude", json!({"type":"result", "model":bad})),
            ("cursor", json!({"type":"result", "model":bad})),
            ("grok", json!({"type":"end", "model":bad})),
            (
                "opencode",
                json!({"type":"step_finish", "part":{"model":bad}}),
            ),
            (
                "pi",
                json!({"type":"message_end", "message":{"role":"assistant", "model":bad}}),
            ),
        ] {
            assert_eq!(
                observed(adapter, record).model.as_deref(),
                Some(bad),
                "{adapter}"
            );
        }
        let event = AgentEvent::new(AgentEventKind::Done, "synthetic", json!({"model":bad}));
        let mut usage = RunUsage::default();
        usage.observe_event("opencode", &event);
        assert_eq!(usage.model.as_deref(), Some(bad));
    }

    /// One record of a failure that repeats one message, the `raw` object the
    /// Codex adapter emits for it (`None`: it suppresses the repeat), and the
    /// model both folds must hold after it. The adapter emits a message's first
    /// record verbatim and a later one reduced to the observations it supplied,
    /// without a model it rejects.
    type FailureStep = (Value, Option<Value>, Option<&'static str>);

    fn failure(kind: &str, usage: Value, model: Option<&str>) -> Value {
        match kind {
            "turn.failed" => json!({"type":kind, "error":{"message":"synthetic"},
                "usage":usage, "model":model}),
            _ => json!({"type":kind, "message":"synthetic", "usage":usage, "model":model}),
        }
    }

    /// The raw lines folded as `observe_output` and the emitted events folded as
    /// `observe_event` hold the same usage after every prefix.
    fn assert_failure_prefix_parity(requested: Option<&str>, steps: Vec<FailureStep>) {
        let mut raw = RunUsage::new(requested, None);
        let mut event = RunUsage::new(requested, None);
        for (index, (record, emitted, model)) in steps.into_iter().enumerate() {
            raw.observe_output("codex", &record);
            if let Some(emitted) = emitted {
                event.observe_event("codex", &codex_event(&emitted));
            }
            assert_eq!(raw, event, "prefix {index}: {record}");
            assert_eq!(raw.model.as_deref(), model, "prefix {index}: {record}");
        }
    }

    // The adapter admits a message's first `turn.failed` with legacy tokens even
    // when no counter changed, so each case opens with one and repeats with `error`.
    #[test]
    fn codex_failure_prefixes_agree_after_an_invalid_first_model() {
        let bad = "bad\u{1b}model";
        let first = failure("turn.failed", json!({"input_tokens":1}), Some(bad));
        assert_failure_prefix_parity(
            Some("requested"),
            vec![
                (first.clone(), Some(first), Some("requested")),
                (
                    failure("error", json!({"input_tokens":1}), Some("bad\u{7f}")),
                    None,
                    Some("requested"),
                ),
                (
                    failure("error", json!({"input_tokens":2}), Some("a\tb")),
                    Some(json!({"type":"error", "usage":{"input_tokens":2}})),
                    Some("requested"),
                ),
                (
                    failure(
                        "turn.failed",
                        json!({"input_tokens":2}),
                        Some("recovered/model"),
                    ),
                    Some(json!({"type":"turn.failed", "usage":{"input_tokens":2},
                        "model":"recovered/model"})),
                    Some("recovered/model"),
                ),
                (
                    failure("error", json!({"input_tokens":2}), Some("recovered/model")),
                    None,
                    Some("recovered/model"),
                ),
            ],
        );
        // Without a requested model the first invalid report leaves it unknown.
        let first = failure("error", json!({}), Some("bad\u{85}"));
        assert_failure_prefix_parity(
            None,
            vec![
                (first.clone(), Some(first), None),
                (
                    failure("error", json!({}), Some("first/model")),
                    Some(json!({"type":"error", "model":"first/model"})),
                    Some("first/model"),
                ),
            ],
        );
    }

    #[test]
    fn codex_failure_prefixes_agree_after_a_valid_then_an_invalid_model() {
        let first = failure(
            "turn.failed",
            json!({"input_tokens":1, "output_tokens":2}),
            Some("reported/model"),
        );
        assert_failure_prefix_parity(
            None,
            vec![
                (first.clone(), Some(first), Some("reported/model")),
                // Invalid model, nothing else changed: the adapter suppresses it, so
                // the raw fold must not take the model either.
                (
                    failure(
                        "error",
                        json!({"input_tokens":1, "output_tokens":2}),
                        Some("bad\u{1b}model"),
                    ),
                    None,
                    Some("reported/model"),
                ),
                // Invalid model with a changed counter: the correction carries only
                // what the record validly supplied, so both folds keep the known model.
                (
                    failure("turn.failed", json!({"input_tokens":3}), Some("bad\u{7f}")),
                    Some(json!({"type":"turn.failed", "usage":{"input_tokens":3}})),
                    Some("reported/model"),
                ),
                (
                    failure("error", json!({"input_tokens":3}), Some("next/model")),
                    Some(json!({"type":"error", "usage":{"input_tokens":3}, "model":"next/model"})),
                    Some("next/model"),
                ),
                (
                    failure("turn.failed", json!({"input_tokens":3}), Some("a\nb")),
                    None,
                    Some("next/model"),
                ),
            ],
        );
    }
    // ── UsageFeed (Amendment 6, ADR 0033) ─────────────────────────────────

    fn start(usage: Value) -> Value {
        json!({"type": "turn.started", "usage": usage})
    }

    fn drained(feed: &UsageFeed, into: RunUsage) -> RunUsage {
        let mut usage = into;
        feed.drain_into(&mut usage);
        usage
    }

    #[test]
    fn a_feed_folds_dropped_records_like_the_raw_entry_point_and_clears_when_drained() {
        let feed = UsageFeed::new("codex");
        feed.observe_dropped(&start(json!({"input_tokens": 8, "output_tokens": 4})));
        feed.observe_dropped(&json!({"type": "thread.started", "model": "synthetic-model"}));
        let usage = drained(&feed, RunUsage::default());
        assert_eq!(counters(&usage), [Some(8), Some(4), None, None, None]);
        assert_eq!(usage.model.as_deref(), Some("synthetic-model"));
        // Drained: a second drain changes nothing.
        let mut again = RunUsage::default();
        feed.drain_into(&mut again);
        assert_eq!(again, RunUsage::default());
    }

    #[test]
    fn many_dropped_records_coalesce_into_one_pending_delta_where_the_last_valid_value_wins() {
        // TV-12.
        let feed = UsageFeed::new("codex");
        for index in 0..10_000 {
            feed.observe_dropped(&json!({
                "type": "turn.started",
                "model": format!("synthetic-model-{index}"),
            }));
        }
        let usage = drained(
            &feed,
            RunUsage {
                tokens_input: Some(3),
                tokens_output: Some(1),
                adapter_version: Some("cli 1".into()),
                ..RunUsage::default()
            },
        );
        assert_eq!(usage.model.as_deref(), Some("synthetic-model-9999"));
        assert_eq!(counters(&usage), [Some(3), Some(1), None, None, None]);
        assert_eq!(usage.adapter_version.as_deref(), Some("cli 1"));
    }

    #[test]
    fn a_drain_keeps_every_field_the_delta_did_not_supply() {
        // M-f: a model-only delta must not clear counters or the version, and a
        // counter-only delta must not clear the model.
        let known = RunUsage {
            tokens_input: Some(1),
            tokens_output: Some(2),
            tokens_reasoning: Some(3),
            tokens_cache_read: Some(4),
            tokens_cache_write: Some(5),
            model: Some("requested/model".into()),
            adapter_version: Some("cli 9".into()),
        };
        let feed = UsageFeed::new("codex");
        feed.observe_dropped(&json!({"type": "turn.started", "model": "start/model"}));
        let usage = drained(&feed, known.clone());
        assert_eq!(usage.model.as_deref(), Some("start/model"));
        assert_eq!(
            RunUsage {
                model: known.model.clone(),
                ..usage
            },
            known
        );

        feed.observe_dropped(&start(json!({"output_tokens": 0})));
        let usage = drained(&feed, known.clone());
        assert_eq!(usage.tokens_output, Some(0), "an explicit zero replaces");
        assert_eq!(
            RunUsage {
                tokens_output: known.tokens_output,
                ..usage
            },
            known
        );
    }

    #[test]
    fn a_drain_never_supplies_the_cli_version() {
        let feed = UsageFeed::new("codex");
        feed.observe_dropped(
            &json!({"type": "turn.started", "adapter_version": "x", "version": "x"}),
        );
        feed.observe_dropped(&start(json!({"input_tokens": 1})));
        assert_eq!(drained(&feed, RunUsage::default()).adapter_version, None);
    }

    #[test]
    fn invalid_unsupported_and_nested_dropped_records_change_nothing() {
        let long = "m".repeat(64 * 1024 + 1);
        let feed = UsageFeed::new("codex");
        for record in [
            json!({"type": "turn.started"}),
            json!({"type": "turn.started", "usage": {"input_tokens": "x"}}),
            json!({"type": "turn.started", "usage": {"input_tokens": -1}}),
            json!({"type": "turn.started", "usage": [8]}),
            json!({"type": "turn.started", "item": {"usage": {"input_tokens": 8}}}),
            json!({"type": "item.started", "usage": {"input_tokens": 8}, "model": "m"}),
            json!({"type": "item.completed", "item": {"type": "error", "usage": {"input_tokens": 9}}}),
            json!({"type": "turn.started", "model": ""}),
            json!({"type": "turn.started", "model": "   "}),
            json!({"type": "turn.started", "model": "a\u{7}b"}),
            json!({"type": "turn.started", "model": "a\nb"}),
            json!({"type": "turn.started", "model": long}),
            json!({"type": "turn.started", "model": 7}),
            json!("a bare string"),
            Value::Null,
            json!([1, 2]),
        ] {
            feed.observe_dropped(&record);
        }
        assert_eq!(drained(&feed, RunUsage::default()), RunUsage::default());
    }

    #[test]
    fn an_invalid_record_never_replaces_a_known_value() {
        let feed = UsageFeed::new("codex");
        feed.observe_dropped(&json!({"type": "turn.started", "model": "good/model",
            "usage": {"input_tokens": 8}}));
        feed.observe_dropped(&json!({"type": "turn.started", "model": "bad\u{1}model",
            "usage": {"input_tokens": 1.5}}));
        let usage = drained(&feed, RunUsage::default());
        assert_eq!(usage.model.as_deref(), Some("good/model"));
        assert_eq!(usage.tokens_input, Some(8));
    }

    #[test]
    fn the_metadata_limit_is_65536_utf8_bytes_and_keeps_the_bytes_it_accepts() {
        let at_limit = "m".repeat(64 * 1024);
        let over = "m".repeat(64 * 1024 + 1);
        // Two-byte characters: 32,768 of them are exactly the limit, and 65,536
        // characters (131,072 bytes) are far over it.
        let multibyte_at_limit = "é".repeat(32 * 1024);
        let multibyte_over = format!("{multibyte_at_limit}x");
        let few_characters_many_bytes = "é".repeat(64 * 1024);
        for (model, kept) in [
            (&at_limit, true),
            (&over, false),
            (&multibyte_at_limit, true),
            (&multibyte_over, false),
            (&few_characters_many_bytes, false),
        ] {
            let feed = UsageFeed::new("codex");
            feed.observe_dropped(&json!({"type": "thread.started", "model": model}));
            let usage = drained(&feed, RunUsage::default());
            assert_eq!(
                usage.model.as_deref(),
                kept.then_some(model.as_str()),
                "{} bytes",
                model.len()
            );
        }
        // An accepted model keeps its bytes: no trimming of its edges.
        let feed = UsageFeed::new("codex");
        feed.observe_dropped(&json!({"type": "thread.started", "model": " spaced/model "}));
        assert_eq!(
            drained(&feed, RunUsage::default()).model.as_deref(),
            Some(" spaced/model ")
        );
    }

    #[test]
    fn a_rejected_oversize_model_leaves_the_pending_model_as_it_was() {
        let feed = UsageFeed::new("codex");
        feed.observe_dropped(&json!({"type": "thread.started", "model": "first/model"}));
        feed.observe_dropped(&json!({"type": "turn.started", "model": "m".repeat(64 * 1024 + 1)}));
        assert_eq!(
            drained(&feed, RunUsage::default()).model.as_deref(),
            Some("first/model")
        );
    }

    #[test]
    fn the_feed_reads_records_as_the_kind_it_was_bound_to() {
        // Another adapter's carrier shape is not a Codex start, and a Codex
        // start is nothing to another kind.
        let codex_start = start(json!({"input_tokens": 8}));
        let claude_result = json!({"type": "result", "usage": {"input_tokens": 7}});
        let codex = UsageFeed::new("codex");
        codex.observe_dropped(&claude_result);
        assert_eq!(drained(&codex, RunUsage::default()), RunUsage::default());
        let claude = UsageFeed::new("claude");
        claude.observe_dropped(&codex_start);
        assert_eq!(drained(&claude, RunUsage::default()), RunUsage::default());
        claude.observe_dropped(&claude_result);
        assert_eq!(drained(&claude, RunUsage::default()).tokens_input, Some(7));
    }

    #[test]
    fn clones_share_one_pending_delta_and_a_drain_clears_it_for_all() {
        let feed = UsageFeed::new("codex");
        let adapter_side = feed.clone();
        adapter_side.observe_dropped(&start(json!({"input_tokens": 8})));
        assert_eq!(drained(&feed, RunUsage::default()).tokens_input, Some(8));
        assert_eq!(
            drained(&adapter_side, RunUsage::default()),
            RunUsage::default()
        );
    }

    #[test]
    fn a_feed_survives_a_panic_while_its_lock_was_held() {
        let feed = UsageFeed::new("codex");
        feed.observe_dropped(&start(json!({"input_tokens": 8})));
        let poisoner = feed.clone();
        let _ = std::thread::spawn(move || {
            let _held = poisoner.pending.lock().unwrap();
            panic!("synthetic panic while holding the feed lock");
        })
        .join();
        assert!(feed.pending.is_poisoned());
        feed.observe_dropped(&json!({"type": "turn.started", "model": "after/poison"}));
        let usage = drained(&feed, RunUsage::default());
        assert_eq!(usage.tokens_input, Some(8));
        assert_eq!(usage.model.as_deref(), Some("after/poison"));
    }

    #[test]
    fn the_feed_equals_the_raw_fold_of_the_same_records_at_every_prefix() {
        // The per-field "last valid value wins" rule makes a fold of parts equal
        // the fold of the whole, so draining at any point is exact.
        let records = [
            start(json!({"input_tokens": 3, "output_tokens": 1})),
            json!({"type": "thread.started", "model": "a/model"}),
            start(json!({"input_tokens": 8, "cached_input_tokens": 2})),
            json!({"type": "turn.failed", "usage": {"output_tokens": 0}, "model": "b/model"}),
            json!({"type": "error", "usage": {"input_tokens": "bad"}, "model": "bad\u{1}"}),
        ];
        for cut in 0..=records.len() {
            let mut raw = RunUsage::default();
            let feed = UsageFeed::new("codex");
            let mut drained_in_parts = RunUsage::default();
            for (index, record) in records[..cut].iter().enumerate() {
                raw.observe_output("codex", record);
                feed.observe_dropped(record);
                // Drain after every second record, as events interleave.
                if index % 2 == 1 {
                    feed.drain_into(&mut drained_in_parts);
                }
            }
            feed.drain_into(&mut drained_in_parts);
            assert_eq!(drained_in_parts, raw, "prefix of {cut} records");
        }
    }
}
