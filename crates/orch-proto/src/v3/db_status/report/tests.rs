use super::*;
use serde_json::{Value, json};

fn wire() -> Value {
    json!({
        "tasks": 4,
        "schema_version": 18,
        "journal_mode": "wal",
        "writer_sync": "normal",
        "wal_backlog_bytes": null,
        "oldest_read_ms": 5,
        "database_path": {"value": {"utf8": "/synthetic/orch.db"}},
        "sizes": {
            "database_bytes": {"value": 8192},
            "blob_bytes": {"value": 7},
            "wal_file_bytes": {"value": 0},
        },
        "generation": {"value": "synthetic"},
        "space": {
            "data": {"value": {"free_bytes": 20, "floor_bytes": 10}},
            "workspaces": {"value": {"free_bytes": 40, "floor_bytes": 10}},
        },
        "row_counts": {"project": [{"table": "runs", "rows": 2}], "daemon": []},
        "job_runs": {
            "since_daemon_started": JOBS.map(|job| json!({
                "job": job,
                "completed_at_ms": {"value": 90},
            })),
        },
        "import_record": {"imported": {
            "completed_at_ms": 50,
            "files": ["agents/_index.json", "state.json", "tasks/_index.json"],
        }},
        "legacy_changes": {"value": [
            {"name": "agents/_index.json", "state": "unchanged", "bytes": 81},
            {"name": "state.json", "state": "changed", "bytes": 120},
            {"name": "tasks/_index.json", "state": "absent"},
        ]},
    })
}

fn round_trip(value: Value) {
    let report: Report = serde_json::from_value(value.clone()).expect("valid status report");
    assert_eq!(
        serde_json::to_value(report).expect("report is serializable"),
        value
    );
}

fn changed(pointer: &str, value: Value) -> Value {
    let mut wire = wire();
    *wire.pointer_mut(pointer).expect("fixture member") = value;
    wire
}

#[test]
fn every_status_value_and_unavailability_reason_round_trips() {
    round_trip(wire());
    for (pointer, reasons) in [
        ("/database_path", &["unrepresentable"][..]),
        (
            "/sizes/database_bytes",
            &["read_failed", "timed_out", "limit_reached"],
        ),
        (
            "/sizes/blob_bytes",
            &["read_failed", "timed_out", "limit_reached"],
        ),
        (
            "/sizes/wal_file_bytes",
            &["absent", "read_failed", "timed_out", "limit_reached"],
        ),
        ("/generation", &["not_recorded"]),
        ("/space/data", &["read_failed", "timed_out"]),
        ("/space/workspaces", &["read_failed", "timed_out"]),
        (
            "/job_runs/since_daemon_started/0/completed_at_ms",
            &["none_since_start"],
        ),
        (
            "/legacy_changes",
            &[
                "unsafe_entry",
                "root_changed",
                "read_failed",
                "timed_out",
                "limit_reached",
            ],
        ),
    ] {
        for reason in reasons {
            round_trip(changed(pointer, json!({"unavailable": reason})));
        }
    }
    let mut none = changed("/import_record", json!("none"));
    none["legacy_changes"] = json!({"unavailable": "no_import"});
    round_trip(none);
    let mut empty = changed("/import_record/imported/files", json!([]));
    empty["legacy_changes"] = json!({"value": []});
    round_trip(empty);
}

#[test]
fn status_refuses_invalid_shapes_bounds_and_cross_field_combinations() {
    for (pointer, value) in [
        ("/database_path", json!({})),
        (
            "/database_path",
            json!({"value": {"utf8": "/synthetic"}, "unavailable": "unrepresentable"}),
        ),
        ("/sizes/database_bytes", json!({"unavailable": "absent"})),
        ("/sizes/blob_bytes", json!({"unavailable": "other"})),
        ("/space/data", json!({"value": [20, 10]})),
        ("/row_counts/project", json!([["runs", 2]])),
        (
            "/row_counts/project",
            json!(vec![json!({"table": "runs", "rows": 0}); 65]),
        ),
        ("/row_counts/daemon", json!([{"table": "tasks", "rows": 0}])),
        ("/job_runs/since_daemon_started/0/job", json!("db.optimize")),
        (
            "/job_runs/since_daemon_started/0",
            json!(["leases.expire", {"value": 1}]),
        ),
        ("/import_record", json!("none")),
        (
            "/import_record/imported/files",
            json!([
                "agents/_index.json",
                "context/_index.json",
                "goals/_index.json",
                "messages/_index.json",
                "state.json",
                "tasks/_index.json",
                "other"
            ]),
        ),
        (
            "/import_record/imported/files",
            json!(["state.json", "state.json"]),
        ),
        ("/legacy_changes", json!({"unavailable": "no_import"})),
        (
            "/legacy_changes/value/0/name",
            json!("messages/_index.json"),
        ),
        ("/legacy_changes/value/1/name", json!("agents/_index.json")),
        ("/legacy_changes/value/1/state", json!("other")),
        (
            "/legacy_changes/value/1",
            json!(["changed", "state.json", 120]),
        ),
        (
            "/legacy_changes/value/1",
            json!({"name": "state.json", "state": "changed"}),
        ),
        (
            "/legacy_changes/value/1",
            json!({"name": "state.json", "state": "changed", "bytes": 120, "sha256": "synthetic"}),
        ),
        (
            "/legacy_changes/value/2",
            json!({"name": "tasks/_index.json", "state": "absent", "bytes": 0}),
        ),
    ] {
        let value = changed(pointer, value);
        assert!(
            serde_json::from_value::<Report>(value).is_err(),
            "{pointer}"
        );
    }

    let mut reversed = wire();
    reversed["legacy_changes"]["value"]
        .as_array_mut()
        .expect("fixture array")
        .swap(0, 2);
    assert!(serde_json::from_value::<Report>(reversed).is_err());

    for field in ["completeness", "missing"] {
        let mut obsolete = wire();
        obsolete[field] = json!(null);
        assert!(
            serde_json::from_value::<Report>(obsolete).is_err(),
            "{field}"
        );
    }
    let report = wire();
    for field in report.as_object().expect("fixture object").keys() {
        let mut omitted = report.clone();
        omitted
            .as_object_mut()
            .expect("fixture object")
            .remove(field);
        assert!(
            serde_json::from_value::<Report>(omitted).is_err(),
            "{field}"
        );
    }
}
