//! Issue 146: a dry run and a write agree on the selected memory limit.
//!
//! One ordinary JSON entity document (a context entry whose `value` is a single string) is imported
//! from identical fresh synthetic sources, once as a dry run and once as a write, at limits chosen well on
//! either side of what the importer needs. The two modes must end with the same exit code and the same
//! refusal phase, a refusal must create nothing below the data home or the project directory, and the
//! source must be byte-identical afterwards. Before the native-row admission repair of issue 680 the dry
//! run accepted every such document at every limit, and the write refused after its first row.
//!
//! The sizes and limits keep a margin of at least 25% from the measured requirement (about 1.47 GB for the
//! 600,000-character entry, about 21 GB for the 16,000,000-character one), so the tests do not pin exact
//! constants of the accounting. (The accounted requirement is not memory use: the process stays under 100 MiB
//! of resident memory for either entry.)
#![cfg(target_os = "linux")]

use serde_json::Value;
use std::collections::BTreeMap;
use std::fs;
use std::path::Path;
use std::process::Command;

const GIB: u64 = 1 << 30;

fn source_with_context_entry(chars: usize) -> tempfile::TempDir {
    let root = tempfile::tempdir().unwrap();
    let base = root.path().join("source/.orchestry");
    fs::create_dir_all(base.join("templates")).unwrap();
    fs::write(base.join("templates/probe.md"), "synthetic template").unwrap();
    fs::create_dir_all(base.join("context")).unwrap();
    let at = "2025-01-01T00:00:00.000Z";
    let document = format!(
        "{{\"created_at\":\"{at}\",\"key\":\"a\",\"updated_at\":\"{at}\",\"value\":\"{}\"}}",
        "x".repeat(chars)
    );
    fs::write(base.join("context/a.json"), document).unwrap();
    root
}

fn source_with_run_prompt(chars: usize) -> tempfile::TempDir {
    let root = tempfile::tempdir().unwrap();
    let base = root.path().join("source/.orchestry");
    fs::create_dir_all(base.join("templates")).unwrap();
    fs::write(base.join("templates/probe.md"), "synthetic template").unwrap();
    fs::create_dir_all(base.join("runs")).unwrap();
    let document = serde_json::json!({
        "id": "run_a", "task_id": "task_missing", "agent_id": "agent_missing", "attempt": 1,
        "status": "succeeded", "started_at": "opaque", "workspace_path": "/not/opened",
        "prompt": "x".repeat(chars),
    });
    fs::write(
        base.join("runs/run_a.json"),
        serde_json::to_vec(&document).unwrap(),
    )
    .unwrap();
    root
}

/// Every file below `.orchestry` with its bytes and mode: a refusal or a dry run must not change any.
fn source_snapshot(root: &Path) -> BTreeMap<String, (Vec<u8>, u32)> {
    use std::os::unix::fs::PermissionsExt;
    fn walk(dir: &Path, base: &Path, out: &mut BTreeMap<String, (Vec<u8>, u32)>) {
        for entry in fs::read_dir(dir).unwrap() {
            let path = entry.unwrap().path();
            let relative = path.strip_prefix(base).unwrap().display().to_string();
            let meta = fs::symlink_metadata(&path).unwrap();
            if meta.is_dir() {
                out.insert(relative, (Vec::new(), meta.permissions().mode()));
                walk(&path, base, out);
            } else {
                out.insert(
                    relative,
                    (fs::read(&path).unwrap(), meta.permissions().mode()),
                );
            }
        }
    }
    let base = root.join("source/.orchestry");
    let mut out = BTreeMap::new();
    walk(&base, &base, &mut out);
    out
}

fn import(root: &Path, limit: Option<u64>, dry: bool) -> (i32, Value) {
    let mut command = Command::new(env!("CARGO_BIN_EXE_orch"));
    command
        .env_clear()
        .env("HOME", root.join("home"))
        .env("TMPDIR", root)
        .env("XDG_CONFIG_HOME", root.join("xdg"))
        .env("XDG_CACHE_HOME", root.join("xdg"))
        .env("XDG_RUNTIME_DIR", root.join("run"))
        .env("ORCHESTRY_GLOBAL_CONFIG_PATH", root.join("global.yml"))
        .env("ORCH_DATA_HOME", root.join("data"))
        .env("ORCH_SOCKET", root.join("socket"))
        .current_dir(root)
        .args(["--json", "import", "--from"])
        .arg(root.join("source"));
    if dry {
        command.arg("--dry-run");
    }
    if let Some(limit) = limit {
        command.arg("--memory-limit-bytes").arg(limit.to_string());
    }
    let output = command.output().unwrap();
    assert!(output.stderr.is_empty(), "{output:?}");
    let report: Value = serde_json::from_slice(&output.stdout).unwrap();
    (output.status.code().unwrap(), report)
}

/// Run both modes on two fresh identical sources and return (dry, write) with the source and
/// destination checks every mode owes, whatever its outcome.
fn both_modes(chars: usize, limit: Option<u64>) -> ((i32, Value), (i32, Value)) {
    both_modes_for(|| source_with_context_entry(chars), limit)
}

fn both_modes_for(
    build: impl Fn() -> tempfile::TempDir,
    limit: Option<u64>,
) -> ((i32, Value), (i32, Value)) {
    let mut outcomes = Vec::new();
    let mut digests = Vec::new();
    for dry in [true, false] {
        let root = build();
        let before = source_snapshot(root.path());
        let (code, report) = import(root.path(), limit, dry);
        assert_eq!(
            source_snapshot(root.path()),
            before,
            "dry={dry}: the source changed"
        );
        let data_home = root.path().join("data").exists();
        if dry {
            assert!(!data_home, "a dry run created a data home: {report}");
        }
        if code != 0 {
            assert_eq!(report["imported"], 0, "dry={dry}: {report}");
            assert_eq!(report["unfinished"], false, "dry={dry}: {report}");
            assert!(!data_home, "dry={dry}: a refusal created a data home");
            assert!(
                !root.path().join("source/.orch-project").exists(),
                "dry={dry}: a refusal wrote the project pointer"
            );
        }
        digests.push(before);
        outcomes.push((code, report));
    }
    assert_eq!(digests[0], digests[1], "the two sources were not identical");
    let write = outcomes.pop().unwrap();
    let dry = outcomes.pop().unwrap();
    (dry, write)
}

fn refusal_phase(report: &Value) -> (&Value, &Value) {
    (
        &report["memory_budget"]["phase"],
        &report["memory_budget"]["mechanism"],
    )
}

#[test]
fn a_dry_run_and_a_write_both_refuse_before_any_write_when_the_limit_cannot_hold_a_large_entry() {
    let (dry, write) = both_modes(600_000, Some(GIB));
    assert_eq!(dry.0, 2, "{}", dry.1);
    assert_eq!(write.0, 2, "{}", write.1);
    assert_eq!(refusal_phase(&dry.1), refusal_phase(&write.1));
    assert_eq!(dry.1["memory_budget"]["phase"], "pre_write", "{}", dry.1);
    assert_eq!(write.1["memory_budget"]["limit"], GIB);
}

#[test]
fn a_dry_run_and_a_write_both_succeed_when_the_limit_holds_a_large_entry() {
    let (dry, write) = both_modes(600_000, Some(2 * GIB));
    assert_eq!(dry.0, 0, "{}", dry.1);
    assert_eq!(write.0, 0, "{}", write.1);
    assert_eq!(write.1["unfinished"], false);
}

#[test]
fn a_document_near_the_source_ceiling_is_refused_by_both_modes_at_the_default_limit() {
    // 16,000,000 characters is inside the 16 MiB source bound. A dry run used to accept it at every limit.
    let (dry, write) = both_modes(16_000_000, None);
    assert_eq!(dry.0, 2, "{}", dry.1);
    assert_eq!(write.0, 2, "{}", write.1);
    assert_eq!(refusal_phase(&dry.1), refusal_phase(&write.1));
    assert_eq!(
        write.1["memory_budget"]["phase"], "pre_write",
        "{}",
        write.1
    );
    assert_eq!(write.1["memory_budget"]["limit"], GIB);
}

#[test]
fn a_document_near_the_source_ceiling_imports_in_both_modes_when_the_limit_holds_it() {
    let (dry, write) = both_modes(16_000_000, Some(32 * GIB));
    assert_eq!(dry.0, 0, "{}", dry.1);
    assert_eq!(write.0, 0, "{}", write.1);
    assert_eq!(write.1["unfinished"], false);
}

const MIB: u64 = 1 << 20;

/// Where the limit sits, not what it is: the smallest limit (to 1 MiB) at which the dry run accepts a 12,000,000
/// character Run prompt is also the smallest at which the write completes, and one MiB below it both refuse
/// before any write. No accounting constant is pinned; a dry run that probes less than the write does moves
/// its threshold below the write's and the first assertion fails.
#[test]
fn the_dry_run_threshold_for_a_large_run_is_the_write_threshold_to_one_mebibyte() {
    let build = || source_with_run_prompt(12_000_000);
    let accepts = |limit: u64| {
        let root = build();
        let before = source_snapshot(root.path());
        let (code, report) = import(root.path(), Some(limit), true);
        assert_eq!(source_snapshot(root.path()), before, "{report}");
        assert!(!root.path().join("data").exists(), "{report}");
        code == 0
    };
    let (mut refused, mut accepted) = (256 * MIB, 4 * GIB);
    assert!(
        !accepts(refused),
        "the dry run accepted at the lower bracket"
    );
    assert!(
        accepts(accepted),
        "the dry run refused at the upper bracket"
    );
    while accepted - refused > MIB {
        let middle = refused + (accepted - refused) / 2;
        if accepts(middle) {
            accepted = middle;
        } else {
            refused = middle;
        }
    }
    let (dry, write) = both_modes_for(build, Some(accepted));
    assert_eq!((dry.0, write.0), (0, 0), "dry {} write {}", dry.1, write.1);
    let (dry, write) = both_modes_for(build, Some(refused));
    assert_eq!((dry.0, write.0), (2, 2), "dry {} write {}", dry.1, write.1);
    assert_eq!(refusal_phase(&dry.1), refusal_phase(&write.1));
    assert_eq!(
        write.1["memory_budget"]["phase"], "pre_write",
        "{}",
        write.1
    );
}
