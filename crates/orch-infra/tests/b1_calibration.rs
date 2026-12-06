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
use sha2::{Digest, Sha256};
use std::any::TypeId;
use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::Command;

const SHAPE: &str = "ORCH_E38_CALIBRATION_SHAPE";
/// Starts the build-identity row the child prints (`E38-BUILD <token> <token> ...`).
const IDENTITY: &str = "E38-BUILD ";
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

/// What this test binary was built from: the same list, in the same order and format,
/// as `build_identity` in the child (`import::event::calibration_tests`). A child whose
/// list differs in any entry is not the build under test.
fn expected_identity() -> Vec<String> {
    let files: [(&str, &[u8]); 7] = [
        ("event.rs", include_bytes!("../src/import/event.rs")),
        ("document.rs", include_bytes!("../src/import/document.rs")),
        ("literal.rs", include_bytes!("../src/import/literal.rs")),
        ("memory.rs", include_bytes!("../src/import/memory.rs")),
        ("readback.rs", include_bytes!("../src/import/readback.rs")),
        ("run.rs", include_bytes!("../../orch-domain/src/run.rs")),
        ("Cargo.lock", include_bytes!("../../../Cargo.lock")),
    ];
    let mut tokens = vec![format!(
        "profile={}",
        if cfg!(debug_assertions) {
            "debug"
        } else {
            "release"
        }
    )];
    for (name, bytes) in files {
        tokens.push(format!("{name}={:x}", Sha256::digest(bytes)));
    }
    tokens.push(format!("sha2={:?}", TypeId::of::<Sha256>()));
    tokens.push(format!(
        "serde_json={:?}",
        TypeId::of::<serde_json::Value>()
    ));
    tokens.push(format!(
        "domain={:?}",
        TypeId::of::<orch_domain::RunEvent>()
    ));
    tokens
}

/// The build identity an executable printed, or `None` when it printed none (an
/// executable from before the identity existed prints no such row).
fn reported_identity(stdout: &str) -> Option<Vec<String>> {
    stdout.lines().find_map(|l| {
        l.find(IDENTITY).map(|at| {
            l[at + IDENTITY.len()..]
                .split_whitespace()
                .map(str::to_owned)
                .collect()
        })
    })
}

/// `Command::output`, retried while Linux refuses to exec a file that another thread's
/// `fork` still holds open for writing (`ETXTBSY`, errno 26). Only the stand-in
/// executables this file writes can hit it, and only under `cargo test`, which runs this
/// binary's tests as threads; each retry is a fresh fork, so the holder gets to its exec.
fn output(command: &mut Command) -> std::process::Output {
    for _ in 0..100_000 {
        match command.output() {
            Err(e) if e.raw_os_error() == Some(26) => std::thread::yield_now(),
            other => return other.unwrap(),
        }
    }
    command.output().unwrap()
}

/// Runs the child once under `executable` with `kind` as its shape.
fn run_child(executable: &Path, kind: &str) -> std::process::Output {
    output(
        Command::new(executable)
            .args(["--exact", CHILD])
            .args(["--nocapture", "--test-threads=1"])
            .env(SHAPE, kind),
    )
}

/// The `orch-infra` unit-test executable in `deps` that was built from the same
/// sources and profile as this test: of every executable that lists the child test,
/// exactly one must report this test's build identity. A directory can hold several
/// builds, and which one is newest says nothing about which one is the build under
/// test, so no match, an executable that reports no identity or a different one, and
/// more than one match all refuse, with each candidate named.
fn unit_test_executable_in(deps: &Path, expected: &[String]) -> Result<PathBuf, String> {
    let mut matching: Vec<PathBuf> = Vec::new();
    let mut notes: Vec<String> = Vec::new();
    let mut names: Vec<PathBuf> = fs::read_dir(deps)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .collect();
    names.sort();
    for path in names {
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
        let listing = output(Command::new(&path).args(["--list", "--format", "terse"]));
        if !listing.status.success()
            || !String::from_utf8_lossy(&listing.stdout)
                .lines()
                .any(|l| l == format!("{CHILD}: test"))
        {
            continue;
        }
        let probe = run_child(&path, "identity");
        let reported = probe
            .status
            .success()
            .then(|| reported_identity(&String::from_utf8_lossy(&probe.stdout)))
            .flatten();
        match reported {
            Some(identity) if identity == expected => matching.push(path),
            Some(_) => notes.push(format!("{name}: built from different sources or profile")),
            None => notes.push(format!("{name}: reports no build identity")),
        }
    }
    match matching.len() {
        1 => Ok(matching.remove(0)),
        0 => Err(format!(
            "no orch-infra unit-test executable in {} was built from this test's sources: {notes:?}",
            deps.display()
        )),
        _ => Err(format!(
            "{} orch-infra unit-test executables in {} claim this build, which one was measured \
             would be ambiguous (remove the stale ones): {matching:?}",
            matching.len(),
            deps.display()
        )),
    }
}

fn unit_test_executable() -> PathBuf {
    let deps = std::env::current_exe()
        .unwrap()
        .parent()
        .unwrap()
        .to_owned();
    unit_test_executable_in(&deps, &expected_identity()).unwrap_or_else(|why| panic!("{why}"))
}

/// One fresh process, one shape: (retained, extra, charged rate, row reservation), each in
/// bytes per source byte. The process must report this test's build identity too: the
/// executable that is measured is the one that was selected, not whatever now sits at
/// its path.
fn measure(executable: &Path, kind: &str) -> (f64, f64, f64, f64) {
    let output = run_child(executable, kind);
    assert!(
        output.status.success(),
        "{kind}: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let text = String::from_utf8(output.stdout).unwrap();
    assert_eq!(
        reported_identity(&text).as_deref(),
        Some(expected_identity().as_slice()),
        "{kind}: the measured process is not this build"
    );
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

/// Benign stand-ins for build artifacts: shell scripts that answer `--list` and the
/// child test the way a real unit-test executable does, with a chosen identity row.
mod stand_ins {
    use super::*;
    use std::time::{Duration, SystemTime};

    /// What a stand-in prints for the child. `None` prints no identity row, as an
    /// executable from before the identity existed would.
    pub struct Artifact<'a> {
        pub hash: &'a str,
        pub lists_child: bool,
        pub identity: Option<Vec<String>>,
        pub age_seconds: u64,
    }

    pub fn write(deps: &Path, artifact: &Artifact) -> PathBuf {
        let list = if artifact.lists_child {
            format!("echo '{CHILD}: test'")
        } else {
            "echo 'other::test: test'".to_owned()
        };
        let row = artifact.identity.as_ref().map_or(String::new(), |tokens| {
            format!("echo 'test {CHILD} ... {IDENTITY}{}'", tokens.join(" "))
        });
        let script =
            format!("#!/bin/sh\ncase \"$*\" in *--list*) {list}; exit 0;; esac\n{row}\nexit 0\n");
        let path = deps.join(format!("orch_infra-{}", artifact.hash));
        fs::write(&path, script).unwrap();
        fs::set_permissions(&path, fs::Permissions::from_mode(0o755)).unwrap();
        let when = SystemTime::now() - Duration::from_secs(artifact.age_seconds);
        fs::File::options()
            .write(true)
            .open(&path)
            .unwrap()
            .set_modified(when)
            .unwrap();
        path
    }
}

fn stale(expected: &[String]) -> Vec<String> {
    let mut other = expected.to_vec();
    let last = other.last_mut().unwrap();
    last.push('0');
    other
}

fn select_among(artifacts: &[stand_ins::Artifact]) -> Result<PathBuf, String> {
    let deps = tempfile::tempdir().unwrap();
    let written: Vec<PathBuf> = artifacts
        .iter()
        .map(|a| stand_ins::write(deps.path(), a))
        .collect();
    unit_test_executable_in(deps.path(), &expected_identity()).map(|chosen| {
        let index = written.iter().position(|w| *w == chosen).unwrap();
        PathBuf::from(artifacts[index].hash)
    })
}

#[test]
fn a_newer_executable_of_another_build_is_not_chosen_over_the_matching_one() {
    let expected = expected_identity();
    let chosen = select_among(&[
        stand_ins::Artifact {
            hash: "1111111111111111",
            lists_child: true,
            identity: Some(expected.clone()),
            age_seconds: 3600,
        },
        stand_ins::Artifact {
            hash: "2222222222222222",
            lists_child: true,
            identity: Some(stale(&expected)),
            age_seconds: 0,
        },
    ]);
    assert_eq!(chosen, Ok(PathBuf::from("1111111111111111")));
}

#[test]
fn the_matching_executable_is_chosen_even_when_it_is_the_newest_and_sorts_last() {
    let expected = expected_identity();
    let chosen = select_among(&[
        stand_ins::Artifact {
            hash: "aaaaaaaaaaaaaaaa",
            lists_child: true,
            identity: Some(stale(&expected)),
            age_seconds: 3600,
        },
        stand_ins::Artifact {
            hash: "bbbbbbbbbbbbbbbb",
            lists_child: true,
            identity: Some(expected),
            age_seconds: 0,
        },
    ]);
    assert_eq!(chosen, Ok(PathBuf::from("bbbbbbbbbbbbbbbb")));
}

#[test]
fn two_executables_that_both_report_this_build_are_refused_as_ambiguous() {
    let expected = expected_identity();
    let refused = select_among(&[
        stand_ins::Artifact {
            hash: "1111111111111111",
            lists_child: true,
            identity: Some(expected.clone()),
            age_seconds: 3600,
        },
        stand_ins::Artifact {
            hash: "2222222222222222",
            lists_child: true,
            identity: Some(expected),
            age_seconds: 0,
        },
    ]);
    let why = refused.unwrap_err();
    assert!(why.contains("ambiguous"), "{why}");
    assert!(
        why.contains("orch_infra-1111111111111111") && why.contains("orch_infra-2222222222222222"),
        "{why}"
    );
}

#[test]
fn an_executable_from_other_sources_alone_is_refused() {
    let expected = expected_identity();
    let refused = select_among(&[stand_ins::Artifact {
        hash: "1111111111111111",
        lists_child: true,
        identity: Some(stale(&expected)),
        age_seconds: 0,
    }]);
    let why = refused.unwrap_err();
    assert!(why.contains("different sources or profile"), "{why}");
}

#[test]
fn an_executable_that_reports_no_identity_is_refused() {
    let refused = select_among(&[stand_ins::Artifact {
        hash: "1111111111111111",
        lists_child: true,
        identity: None,
        age_seconds: 0,
    }]);
    let why = refused.unwrap_err();
    assert!(why.contains("reports no build identity"), "{why}");
}

#[test]
fn an_executable_that_does_not_list_the_child_is_ignored_even_when_it_reports_this_build() {
    let expected = expected_identity();
    let refused = select_among(&[stand_ins::Artifact {
        hash: "1111111111111111",
        lists_child: false,
        identity: Some(expected),
        age_seconds: 0,
    }]);
    assert!(
        refused
            .unwrap_err()
            .contains("no orch-infra unit-test executable")
    );
}

#[test]
fn an_empty_directory_is_refused() {
    assert!(select_among(&[]).is_err());
}

#[test]
fn a_measurement_from_a_process_of_another_build_panics_before_its_numbers_are_read() {
    let deps = tempfile::tempdir().unwrap();
    let path = deps.path().join("orch_infra-1111111111111111");
    let identity = stale(&expected_identity()).join(" ");
    fs::write(
        &path,
        format!(
            "#!/bin/sh\necho '{IDENTITY}{identity}'\necho 'E38 scalars retained 1 extra 1 rate 192 row 400'\n"
        ),
    )
    .unwrap();
    fs::set_permissions(&path, fs::Permissions::from_mode(0o755)).unwrap();
    let caught = std::panic::catch_unwind(|| measure(&path, "scalars"));
    let message = *caught.unwrap_err().downcast::<String>().unwrap();
    assert!(message.contains("not this build"), "{message}");
}

#[test]
fn an_executable_whose_identity_differs_in_any_single_entry_is_refused() {
    let expected = expected_identity();
    for index in 0..expected.len() {
        let mut other = expected.clone();
        other[index].push('0');
        let refused = select_among(&[stand_ins::Artifact {
            hash: "1111111111111111",
            lists_child: true,
            identity: Some(other),
            age_seconds: 0,
        }]);
        let token = expected[index].split('=').next().unwrap();
        assert!(
            refused.is_err(),
            "an identity that differs in `{token}` was accepted"
        );
    }
}

#[test]
fn the_identity_names_the_profile_every_source_and_every_linked_build() {
    let names: Vec<String> = expected_identity()
        .iter()
        .map(|t| t.split('=').next().unwrap().to_owned())
        .collect();
    assert_eq!(
        names,
        [
            "profile",
            "event.rs",
            "document.rs",
            "literal.rs",
            "memory.rs",
            "readback.rs",
            "run.rs",
            "Cargo.lock",
            "sha2",
            "serde_json",
            "domain"
        ]
    );
}
