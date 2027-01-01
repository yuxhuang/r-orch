use super::*;
use clap::Parser;

fn cli(args: &[&str]) -> crate::tree::Cli {
    crate::tree::Cli::try_parse_from(["orch"].into_iter().chain(args.iter().copied()))
        .expect("parse the global flags")
}

/// One run with exactly these variables set.
fn invoke(args: &[&str], cwd: &Path, set: &[(&str, &Path)]) -> (ExitCode, String, String) {
    let (mut stdout, mut stderr) = (Vec::new(), Vec::new());
    let var = |name: &str| {
        set.iter()
            .find(|(key, _)| *key == name)
            .map(|(_, value)| value.as_os_str().to_owned())
    };
    let code = run_with(&cli(args), cwd, var, &mut stdout, &mut stderr);
    let text = |bytes| String::from_utf8(bytes).expect("text output");
    (code, text(stdout), text(stderr))
}

#[test]
fn offline_vacuum_refuses_every_agent_context_before_reading_a_path() {
    let root = tempfile::tempdir().expect("create a private vacuum fixture");
    let project = root.path().join("project");
    let home = ("ORCH_DATA_HOME", root.path());
    let marked = Path::new("synthetic");
    for (args, set) in [
        (&["--agent", "agt_demo"][..], vec![home]),
        (&[], vec![home, ("ORCH_AGENT_ID", marked)]),
        (&[], vec![home, ("ORCH_TASK_ID", marked)]),
    ] {
        let (code, stdout, stderr) = invoke(args, &project, &set);
        assert_eq!(code, ExitCode::from(2), "{args:?} {set:?}");
        assert_eq!(stdout, "");
        assert_eq!(stderr, "db vacuum is owner-only\n");
    }

    // The owner gets as far as the project directory, which is absent.
    let (code, stdout, stderr) = invoke(&[], &project, &[home]);
    assert_eq!(code, ExitCode::from(1));
    assert_eq!(stdout, "");
    assert!(
        stderr.starts_with("cannot resolve the project directory: "),
        "{stderr}"
    );
    assert_eq!(root.path().read_dir().expect("the fixture").count(), 0);
}

#[test]
fn offline_vacuum_needs_a_home_and_is_not_registered() {
    let root = tempfile::tempdir().expect("create a private vacuum fixture");
    let (code, _, stderr) = invoke(&[], root.path(), &[]);
    assert_eq!(code, ExitCode::from(2));
    assert_eq!(stderr, "db vacuum needs HOME or ORCH_DATA_HOME\n");
    assert!(crate::tree::Cli::try_parse_from(["orch", "db", "vacuum"]).is_err());
}

fn reported(outcome: &VacuumOutcome, format: Option<StructuredFormat>) -> (String, String) {
    let (mut stdout, mut stderr) = (Vec::new(), Vec::new());
    report(outcome, format, &mut stdout, &mut stderr).expect("write the outcome");
    let text = |bytes| String::from_utf8(bytes).expect("text output");
    (text(stdout), text(stderr))
}

#[test]
fn a_vacuum_outcome_is_escaped_and_a_refusal_goes_to_stderr() {
    let done = VacuumOutcome {
        exit_code: 0,
        quota_exceeded: false,
        detail: "the database is rebuilt".into(),
    };
    assert_eq!(
        reported(&done, None),
        ("the database is rebuilt\n".into(), String::new())
    );

    let short = VacuumOutcome {
        exit_code: 1,
        quota_exceeded: true,
        detail: "quota_exceeded: \u{1b}\u{202e}".into(),
    };
    let (stdout, stderr) = reported(&short, None);
    assert_eq!(stdout, "");
    assert_eq!(stderr, "quota_exceeded: \\u{1b}\\u{202e}\n");

    for format in [StructuredFormat::Json, StructuredFormat::Yaml] {
        let (stdout, stderr) = reported(&short, Some(format));
        assert_eq!(stderr, "");
        assert!(!stdout.contains(['\u{1b}', '\u{202e}']), "{stdout:?}");
        let value: serde_json::Value = match format {
            StructuredFormat::Json => serde_json::from_str(&stdout).expect("one JSON document"),
            StructuredFormat::Yaml => serde_yaml_ng::from_str(&stdout).expect("one YAML document"),
        };
        assert_eq!(
            value,
            serde_json::json!({
                "exit_code": 1,
                "quota_exceeded": true,
                "detail": short.detail,
            })
        );
    }
}
