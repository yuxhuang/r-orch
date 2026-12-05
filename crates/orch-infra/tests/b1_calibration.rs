//! The charged event-tree rate against measured trees (E38, B1). Linux only, like the
//! importer's other checks. Every input is a synthetic event line the test builds itself.
//!
//! The child half is `import::event::calibration_tests::child_measures_one_shape` in the
//! `orch-infra` unit-test executable: it needs the crate-private decoder and the charged
//! constants, and it prints what it measured beside the rates the importer charges. This
//! is the parent half. It lives here because `spawn_gate` forbids a process builder in a
//! `src/` file, and it starts one fresh child per shape so that one shape's freed memory
//! cannot be reused by the next. Nothing the child prints is trusted beyond its numbers:
//! a child that fails, or prints no row, fails the test.
use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::PathBuf;
use std::process::Command;
use std::time::SystemTime;

const SHAPE: &str = "ORCH_E38_CALIBRATION_SHAPE";
const CHILD: &str = "import::event::calibration_tests::child_measures_one_shape";

/// Every shape the child can measure. Each is a 65,000-byte event whose `data` is the
/// densest tree of its kind that the importer's limits admit.
const SHAPES: [&str; 7] = [
    "objects",
    "arrays",
    "chain_arrays",
    "chain_objects",
    "chain_mixed",
    "scalars",
    "wide_objects",
];

/// The `orch-infra` unit-test executable, beside this test binary in `target/*/deps`.
/// A directory can hold several builds (a different feature set gets a different hash),
/// so only an executable that lists the child test counts, and of those the most
/// recently built one does.
fn unit_test_executable() -> PathBuf {
    let deps = std::env::current_exe()
        .unwrap()
        .parent()
        .unwrap()
        .to_owned();
    let mut found: Vec<(SystemTime, PathBuf)> = Vec::new();
    for entry in fs::read_dir(&deps).unwrap() {
        let path = entry.unwrap().path();
        let name = path.file_name().unwrap().to_string_lossy().into_owned();
        let Some(hash) = name.strip_prefix("orch_infra-") else {
            continue;
        };
        let built = path.metadata().unwrap();
        if hash.len() != 16
            || !hash.bytes().all(|b| b.is_ascii_hexdigit())
            || !built.is_file()
            || built.permissions().mode() & 0o111 == 0
        {
            continue;
        }
        let listing = Command::new(&path)
            .args(["--list", "--format", "terse"])
            .output()
            .unwrap();
        if listing.status.success()
            && String::from_utf8_lossy(&listing.stdout)
                .lines()
                .any(|l| l == format!("{CHILD}: test"))
        {
            found.push((built.modified().unwrap(), path));
        }
    }
    found.sort();
    found
        .pop()
        .unwrap_or_else(|| panic!("no orch-infra unit-test executable in {}", deps.display()))
        .1
}

/// One fresh process, one shape: (retained, extra, charged rate, row reservation), each in
/// bytes per source byte.
fn measure(executable: &PathBuf, kind: &str) -> (f64, f64, f64, f64) {
    let output = Command::new(executable)
        .args(["--exact", CHILD])
        .args(["--nocapture", "--test-threads=1"])
        .env(SHAPE, kind)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{kind}: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let text = String::from_utf8(output.stdout).unwrap();
    // libtest prints "test <name> ... " before captured output under --nocapture.
    let row = text
        .lines()
        .find_map(|l| l.find("E38 ").map(|at| &l[at..]))
        .unwrap_or_else(|| panic!("{text}"));
    let fields: Vec<&str> = row.split_whitespace().collect();
    assert_eq!(fields.len(), 10, "{row}");
    assert_eq!(fields[1], kind, "{row}");
    (
        fields[3].parse().unwrap(),
        fields[5].parse().unwrap(),
        fields[7].parse().unwrap(),
        fields[9].parse().unwrap(),
    )
}

#[test]
fn the_charged_rate_covers_every_measured_worst_shape_and_the_old_rate_did_not() {
    let executable = unit_test_executable();
    let mut worst = 0f64;
    for kind in SHAPES {
        let (retained, extra, rate, row) = measure(&executable, kind);
        assert!(
            retained <= rate,
            "{kind}: measured {retained:.1} B/byte exceeds the charge {rate}"
        );
        // A row in flight: its tree plus the build-and-check scratch, which is what the
        // stream reserves for one row before decoding it.
        assert!(
            extra <= row,
            "{kind}: a row in flight held {extra:.1} B/byte, the reservation covers {row:.1}"
        );
        worst = worst.max(retained);
    }
    assert!(
        worst > 128.0,
        "the worst measured shape is {worst:.1}: the earlier 128 B/byte was too low"
    );
}
