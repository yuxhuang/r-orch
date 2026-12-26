//! The model and CLI version a run durably keeps when the model is named where
//! no emitted event carries it: beside OpenCode's last step (ADR 0040), or in a
//! record the adapter emits nothing for (ADR 0033). Real coordinator, file and
//! SQLite stores, synthetic child scripts.
//!
//! The CLI version is unknown in every scene: 1.1 probes for none (owner
//! decision E401).

use super::*;

const EARLIER: &str = "synthetic-earlier-model";

/// A child that prints `records` and then ends by itself with `code`.
fn ending(records: &[&str], code: i32) -> String {
    let lines: String = records
        .iter()
        .map(|record| format!("printf '%s\\n' '{record}'\n"))
        .collect();
    format!("{lines}exit {code}")
}

/// What every store holds for the run, after its replay and a reopen.
fn assert_kept(seen: &Seen, status: RunStatus, expected: orch_core::RunUsage, label: &str) {
    assert_eq!(seen.settled.status, status, "{label}");
    assert_eq!(seen.settled.usage, Some(expected), "{label}");
    assert_eq!(seen.settled.leases, 0, "{label}");
    assert_eq!(seen.replayed, seen.settled, "{label}: the replay");
    assert_eq!(seen.reopened, seen.settled, "{label}: the reopen");
}

fn model_only(model: Option<&str>) -> orch_core::RunUsage {
    orch_core::RunUsage {
        model: model.map(str::to_owned),
        ..Default::default()
    }
}

/// OpenCode names the model outside the last step's body, on success and on a
/// failed step.
#[tokio::test]
async fn an_opencode_model_named_beside_the_last_step_reaches_the_run() {
    let scenes = [
        (
            r#"{"type":"step_finish","model":"synthetic-reported-model","part":{"reason":"stop","tokens":{"input":3,"output":0}}}"#,
            0,
            RunStatus::Succeeded,
        ),
        (
            r#"{"type":"step_finish","model":"synthetic-reported-model","part":{"reason":"error","error":"synthetic failure","tokens":{"input":3,"output":0}}}"#,
            1,
            RunStatus::Failed,
        ),
    ];
    for kind in BACKENDS {
        for (record, code, status) in scenes {
            let seen = run_once(kind, "opencode", "opencode", &ending(&[record], code)).await;
            let expected = orch_core::RunUsage {
                tokens_input: Some(3),
                tokens_output: Some(0),
                ..model_only(Some(REPORTED))
            };
            assert_kept(&seen, status, expected, &format!("{kind} exit {code}"));
        }
    }
}

/// A record that becomes no event still names the run's model: with no event
/// after it at all, and ahead of a later event that names another. Codex's
/// start records stay unread (#887).
#[tokio::test]
async fn a_model_named_only_by_a_suppressed_record_reaches_the_run() {
    for kind in BACKENDS {
        let step = r#"{"type":"step_start","part":{"model":"synthetic-reported-model"}}"#;
        let seen = run_once(kind, "opencode", "opencode", &ending(&[step], 1)).await;
        assert_kept(&seen, RunStatus::Failed, model_only(Some(REPORTED)), kind);
        assert!(
            seen.settled.events.is_empty(),
            "{kind}: the start is silent"
        );

        // Stream order decides: the later event's model replaces the start's.
        let earlier = format!(r#"{{"type":"step_start","part":{{"model":"{EARLIER}"}}}}"#);
        let done = r#"{"type":"step_finish","model":"synthetic-reported-model","part":{"reason":"stop","tokens":{"input":5}}}"#;
        let seen = run_once(kind, "opencode", "opencode", &ending(&[&earlier, done], 0)).await;
        let expected = orch_core::RunUsage {
            tokens_input: Some(5),
            ..model_only(Some(REPORTED))
        };
        assert_kept(&seen, RunStatus::Succeeded, expected, kind);

        let start = r#"{"type":"turn.started","model":"synthetic-reported-model","usage":{"input_tokens":999}}"#;
        let seen = run_once(kind, "codex", "codex", &ending(&[start], 1)).await;
        assert_kept(&seen, RunStatus::Failed, model_only(Some(REQUESTED)), kind);
    }
}

/// A run stopped from outside keeps what a silent record had named.
#[tokio::test]
async fn a_stopped_run_keeps_the_model_of_its_suppressed_record() {
    let start = r#"{"type":"step_start","part":{"model":"synthetic-reported-model"}}"#;
    // The text record the stop waits to see among the run's live events.
    let up = format!(r#"{{"type":"text","part":{{"text":{{"text":"{UP}"}}}}}}"#);
    // Ends with its own test directory if nothing else stops it.
    let body = format!(
        "printf '%s\\n' '{start}'\nprintf '%s\\n' '{up}'\n\
         while [ -f \"$0\" ]; do /bin/sleep 0.02; done"
    );
    for kind in BACKENDS {
        let seen = run_with_attempts(kind, "opencode", "opencode", &body, 1, Interrupt::Stop).await;
        assert_kept(
            &seen,
            RunStatus::Cancelled,
            model_only(Some(REPORTED)),
            kind,
        );
    }
}

/// No model asked for and none named, and no count reported: all seven values
/// stay unknown, on success and on failure.
#[tokio::test]
async fn a_run_nobody_named_a_model_for_keeps_it_unknown() {
    let done: &[&str] = &[r#"{"type":"turn.completed"}"#];
    for kind in BACKENDS {
        for (records, code, status) in
            [(done, 0, RunStatus::Succeeded), (&[], 1, RunStatus::Failed)]
        {
            let body = ending(records, code);
            let seen =
                run_requesting(None, kind, "codex", "codex", &body, 1, Interrupt::Never).await;
            let label = format!("{kind} exit {code}");
            assert_kept(&seen, status, orch_core::RunUsage::default(), &label);
        }
    }
}
