//! Storage health in `orch doctor` and `orch status` (contract 4A), **inactive**:
//! the client speaks protocol 2, whose replies carry no `health` member, and
//! without one both commands print and exit as before.
//!
//! Only the owner's CLI session is sent the member, so its absence says nothing
//! about the storage and prints nothing.

use orch_core::clock::iso_from_epoch_ms;
use orch_proto::v3::storage_health::{Backlog, StorageHealth, ToolFailure};
use serde::Serialize;

use crate::output::{Color, Icon, Styles};

/// A printed view with the member only the owner's CLI session has. Without
/// the member the view is printed by itself.
#[derive(Debug, Serialize)]
pub(crate) struct Diagnosed<'a, T> {
    #[serde(flatten)]
    pub(crate) view: T,
    pub(crate) health: &'a StorageHealth,
}

/// Whether `health` names something wrong, which fails the command. A
/// checkpoint job which does not run is not wrong.
pub(crate) fn reports(health: Option<&StorageHealth>) -> bool {
    health.is_some_and(|health| !failures(health).is_empty())
}

/// The storage block of a doctor report: what is wrong, or that nothing is, and
/// whether no checkpoint job runs.
pub(crate) fn block(styles: &Styles, health: &StorageHealth) -> String {
    let mut out = failure_lines(styles, health);
    if out.is_empty() {
        let icon = styles.paint(Color::Green, styles.icon(Icon::Done));
        out.push_str(&line(styles, &icon, "no failure reported"));
    }
    if health.checkpoint.is_none() {
        let icon = styles.dim("—");
        out.push_str(&line(styles, &icon, "checkpoint not running"));
    }
    out.push('\n');
    out
}

/// One line for each thing wrong, and nothing when nothing is.
pub(crate) fn failure_lines(styles: &Styles, health: &StorageHealth) -> String {
    let icon = styles.paint(Color::Red, styles.icon(Icon::Failed));
    failures(health)
        .iter()
        .map(|failure| line(styles, &icon, failure))
        .collect()
}

/// The shape of a check line.
fn line(styles: &Styles, icon: &str, detail: &str) -> String {
    let detail = styles.dim(&format!(" {detail}"));
    format!("  {icon}  {:<12}{detail}\n", "storage")
}

fn failures(health: &StorageHealth) -> Vec<String> {
    // Every member by name: a new one does not build until it is printed.
    let StorageHealth {
        writer,
        pooled_read_failures,
        checkpoint,
        finishes,
        last_tool_failure,
    } = health;
    let mut found = Vec::new();
    if let Some(writer) = writer {
        let causes: Vec<String> = writer
            .causes
            .as_slice()
            .iter()
            .map(|pair| format!("{} {}", name(&pair.side), name(&pair.cause)))
            .collect();
        found.push(format!(
            "writer latched until restart, seen on the {} connection: {}",
            name(&writer.connection),
            causes.join(", ")
        ));
    }
    if let Some(streak) = pooled_read_failures {
        found.push(format!("{streak} pooled reads failed in a row"));
    }
    if let Some(checkpoint) = checkpoint {
        if let Some(calls) = checkpoint.failing_calls {
            found.push(format!("{calls} checkpoint calls in a row busy or failed"));
        }
        if let Some(backlog) = &checkpoint.backlog {
            found.push(over(backlog));
        }
    }
    match finishes {
        None => found.push("finish counts not readable".into()),
        Some(counts) => {
            if counts.unspooled > 0 {
                found.push(format!(
                    "{} finishes neither spooled nor committed",
                    counts.unspooled
                ));
            }
            if counts.counter_exhausted {
                found.push("finish counter exhausted".into());
            }
        }
    }
    for (tool, failure) in [
        ("backup", last_tool_failure.backup),
        ("export", last_tool_failure.export),
        ("query", last_tool_failure.query),
    ] {
        if let Some(ToolFailure { at, code }) = failure {
            found.push(format!(
                "last {tool} failed: {} at {}",
                name(&code),
                iso_from_epoch_ms(at)
            ));
        }
    }
    found
}

fn over(backlog: &Backlog) -> String {
    let mut text = format!(
        "checkpoint backlog of {} bytes over its ceiling for {} ms",
        backlog.bytes, backlog.over_ms
    );
    if let Some(age) = backlog.oldest_read_ms {
        text.push_str(&format!(", oldest read {age} ms old"));
    }
    if let Some(outcome) = &backlog.last_outcome {
        text.push_str(&format!(", last call {}", name(outcome)));
    }
    text
}

/// The wire name of one of the closed names.
fn name<T: Serialize>(value: &T) -> String {
    match serde_json::to_value(value) {
        Ok(serde_json::Value::String(name)) => name,
        _ => "unknown".into(),
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use serde_json::{Value, json};

    /// Nothing is wrong, and no checkpoint job runs.
    pub(crate) fn clear() -> Value {
        json!({
            "writer": null, "pooled_read_failures": null, "checkpoint": null,
            "finishes": {"unspooled": 0, "counter_exhausted": false},
            "last_tool_failure": {"backup": null, "export": null, "query": null},
        })
    }

    pub(crate) fn health(report: Value) -> StorageHealth {
        serde_json::from_value(report).expect("an invented report")
    }

    /// [`clear`] with the value at `pointer` replaced.
    pub(crate) fn with(pointer: &str, value: Value) -> StorageHealth {
        let mut report = clear();
        *report.pointer_mut(pointer).expect("the fixture has it") = value;
        health(report)
    }

    fn text(health: &StorageHealth) -> String {
        block(&Styles::plain(), health)
    }

    #[test]
    fn a_healthy_report_fails_nothing_and_a_job_which_does_not_run_is_not_a_failure() {
        let healthy = health(clear());
        assert!(!reports(Some(&healthy)));
        assert!(!reports(None));
        assert_eq!(failure_lines(&Styles::plain(), &healthy), "");
        assert_eq!(
            text(&healthy),
            "  ✓  storage      no failure reported\n  —  storage      checkpoint not running\n\n"
        );

        let quiet = with(
            "/checkpoint",
            json!({"failing_calls": null, "backlog": null}),
        );
        assert!(!reports(Some(&quiet)));
        assert_eq!(text(&quiet), "  ✓  storage      no failure reported\n\n");
    }

    /// Each member alone, exhaustion and unreadable counts included.
    #[test]
    fn each_failure_alone_fails_the_command_and_is_named() {
        for (pointer, value, line) in [
            (
                "/writer",
                json!({"connection": "tool", "causes": [
                    {"side": "operation", "cause": "sqlite_corrupt"},
                    {"side": "rollback", "cause": "rollback_left_transaction_open"},
                ]}),
                "writer latched until restart, seen on the tool connection: \
                 operation sqlite_corrupt, rollback rollback_left_transaction_open",
            ),
            (
                "/pooled_read_failures",
                json!(3),
                "3 pooled reads failed in a row",
            ),
            (
                "/checkpoint",
                json!({"failing_calls": 4, "backlog": null}),
                "4 checkpoint calls in a row busy or failed",
            ),
            (
                "/checkpoint",
                json!({"failing_calls": null, "backlog": {
                    "bytes": 9, "over_ms": 8, "oldest_read_ms": 7, "last_outcome": "held_back",
                }}),
                "checkpoint backlog of 9 bytes over its ceiling for 8 ms, \
                 oldest read 7 ms old, last call held_back",
            ),
            (
                "/checkpoint",
                json!({"failing_calls": null, "backlog": {
                    "bytes": 9, "over_ms": 8, "oldest_read_ms": null, "last_outcome": null,
                }}),
                "checkpoint backlog of 9 bytes over its ceiling for 8 ms",
            ),
            ("/finishes", json!(null), "finish counts not readable"),
            (
                "/finishes/unspooled",
                json!(2),
                "2 finishes neither spooled nor committed",
            ),
            (
                "/finishes/counter_exhausted",
                json!(true),
                "finish counter exhausted",
            ),
            (
                "/last_tool_failure/backup",
                json!({"at": 1000, "code": "space"}),
                "last backup failed: space at 1970-01-01T00:00:01.000Z",
            ),
            (
                "/last_tool_failure/export",
                json!({"at": 1000, "code": "too_large"}),
                "last export failed: too_large at 1970-01-01T00:00:01.000Z",
            ),
            (
                "/last_tool_failure/query",
                json!({"at": 1000, "code": "unavailable"}),
                "last query failed: unavailable at 1970-01-01T00:00:01.000Z",
            ),
        ] {
            let health = with(pointer, value);
            assert!(reports(Some(&health)), "{pointer}");
            assert_eq!(
                failure_lines(&Styles::plain(), &health),
                format!("  ✕  storage      {line}\n"),
                "{pointer}"
            );
        }
    }
}
