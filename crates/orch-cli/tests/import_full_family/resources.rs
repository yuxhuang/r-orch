//! Whole-process evidence on admitted maximum attachment and long JSONL bytes.
use super::attachments;
use serde_json::Value;
use std::{fs, path::Path, process::Command};

fn measured(root: &Path, args: &[&str], expected: i32) -> Value {
    let metrics = root.join("metrics");
    let output = Command::new("python3")
        .env_clear()
        .env("HOME", root.join("home"))
        .env("TMPDIR", root)
        .env("XDG_CONFIG_HOME", root.join("config"))
        .env("XDG_CACHE_HOME", root.join("cache"))
        .env("XDG_RUNTIME_DIR", root.join("runtime"))
        .env("ORCHESTRY_GLOBAL_CONFIG_PATH", root.join("global.yml"))
        .env("ORCH_DATA_DIR", root.join("data"))
        .env("ORCH_SOCKET", root.join("socket"))
        .env("LC_ALL", "C")
        .args([
            "-I",
            "-c",
            r#"import subprocess,sys,time,resource
start=time.monotonic()
try: result=subprocess.run(sys.argv[2:],timeout=30)
except subprocess.TimeoutExpired: sys.exit(124)
peak=resource.getrusage(resource.RUSAGE_CHILDREN).ru_maxrss
open(sys.argv[1],'w').write(str(peak)+' '+str(time.monotonic()-start))
sys.exit(result.returncode)"#,
        ])
        .arg(&metrics)
        .arg(env!("CARGO_BIN_EXE_orch"))
        .args(["--json", "import", "--from"])
        .arg(root.join("source"))
        .args(args)
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(expected), "{output:?}");
    let metrics = fs::read_to_string(metrics).unwrap();
    let values: Vec<_> = metrics.lines().last().unwrap().split_whitespace().collect();
    let rss: u64 = values[0].parse().unwrap();
    let elapsed: f64 = values[1].parse().unwrap();
    println!("integrated import resources: args={args:?} peak_kib={rss} elapsed_s={elapsed}");
    assert!(rss <= 1024 * 1024, "whole-process peak RSS: {rss} KiB");
    assert!(elapsed <= 30.0, "R116 wall time: {elapsed}s");
    serde_json::from_slice(&output.stdout).unwrap()
}
#[test]
fn maximum_attachment_and_long_event_line_keep_whole_process_bounded() {
    let root = tempfile::tempdir().unwrap();
    attachments::source(root.path());
    let base = root.path().join("source/.orchestry");
    fs::create_dir_all(base.join("runs")).unwrap();
    fs::File::create(base.join("runs/run_long.jsonl"))
        .unwrap()
        .set_len(256 * 1024 * 1024)
        .unwrap();
    fs::File::create(base.join("attachments/attached/bytes.bin"))
        .unwrap()
        .set_len(64 * 1024 * 1024)
        .unwrap();
    let dry = measured(root.path(), &["--dry-run"], 0);
    assert_eq!(dry["preflight"]["counts"]["run_event_gaps"], 1);
    assert!(!root.path().join("data").exists());
    let written = measured(root.path(), &[], 1);
    assert_eq!(written["preflight"], dry["preflight"]);
    let resumed = measured(root.path(), &["--resume"], 1);
    assert_eq!(resumed["preflight"], dry["preflight"]);
}
#[test]
fn oversized_attachment_refuses_before_destination_creation() {
    let root = tempfile::tempdir().unwrap();
    attachments::source(root.path());
    fs::File::create(
        root.path()
            .join("source/.orchestry/attachments/attached/bytes.bin"),
    )
    .unwrap()
    .set_len(64 * 1024 * 1024 + 1)
    .unwrap();
    for args in [&["--dry-run"][..], &[][..]] {
        let outcome = measured(root.path(), args, 2);
        assert_eq!(
            outcome["preflight"]["refusals"]["listed"][0]["rule"],
            "bytes"
        );
        assert!(!root.path().join("data").exists());
    }
}

#[test]
fn generated_seed_corpus_retains_every_supported_family_and_replays() {
    fn copy(source: &Path, dest: &Path) {
        fs::create_dir_all(dest).unwrap();
        for entry in fs::read_dir(source).unwrap() {
            let entry = entry.unwrap();
            let target = dest.join(entry.file_name());
            if entry.file_type().unwrap().is_dir() {
                copy(&entry.path(), &target);
            } else {
                fs::copy(entry.path(), target).unwrap();
            }
        }
    }
    let root = tempfile::tempdir().unwrap();
    copy(
        &Path::new(env!("CARGO_MANIFEST_DIR")).join("../../fixtures/storage/generated/small"),
        &root.path().join("source"),
    );
    let before = super::source_safety::source_snapshot(root.path());
    let dry = measured(root.path(), &["--dry-run"], 0);
    // Every generated Agent has an explicit non-auto policy; preserve the
    // corpus byte for byte, including its default for future Agents.
    assert_eq!(dry["preflight"]["preapproval_requires_confirmation"], false);
    assert!(!root.path().join("data").exists());
    assert_eq!(super::source_safety::source_snapshot(root.path()), before);
    let written = measured(root.path(), &[], 1);
    assert_eq!(written["preflight"], dry["preflight"]);
    let rows = super::source_safety::observe(root.path(), "data");
    for table in [
        "tasks",
        "agents",
        "goals",
        "teams",
        "messages",
        "context_entries",
        "runs",
        "run_events",
        "task_attachments",
        "retry_queue",
        "blobs",
    ] {
        assert!(
            !rows[table].as_array().unwrap().is_empty(),
            "{table}: missing generated family"
        );
    }
    measured(root.path(), &["--resume"], 1);
    assert_eq!(super::source_safety::observe(root.path(), "data"), rows);
    assert_eq!(super::source_safety::source_snapshot(root.path()), before);
}
