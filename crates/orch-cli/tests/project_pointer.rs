//! Offline proofs for the two sides of R107. These tests never start a daemon.
use orch_client::{resolve_data_dir, scan_legacy_state};
use orch_infra::data_dir::paths::{read_project_record, write_project_record};
use orch_infra::data_dir::{Holder, LockKind, init};
use std::fs::{self, DirBuilder};
use std::os::unix::fs::DirBuilderExt;

#[test]
fn client_reads_the_infra_project_record() {
    let scratch = tempfile::tempdir().expect("private fixture");
    let root = scratch.path().canonicalize().expect("fixture path");
    let home = root.join("daemons");
    let data = root.join("project-data");
    DirBuilder::new()
        .mode(0o700)
        .create(&data)
        .expect("private data directory");
    let id = "fixture-A_01";
    write_project_record(&home, id, &data).expect("infra writes the record");
    assert_eq!(
        resolve_data_dir(None, &home, id).expect("client reads the record"),
        data
    );

    let project_records = home.join("projects");
    let record = fs::read_dir(&project_records)
        .expect("list fixture records")
        .next()
        .expect("one record")
        .expect("read the entry")
        .path();
    let absent =
        resolve_data_dir(None, &home, "absent").expect_err("no fallback for a missing record");
    assert_eq!(absent.exit_code(), 2);
    assert!(absent.to_string().contains("there is no record"));
    fs::write(&record, b"/first\n/second\n").expect("replace fixture record");
    let error = resolve_data_dir(None, &home, id).expect_err("malformed record is refused");
    assert_eq!(error.exit_code(), 2);
    assert!(
        error
            .to_string()
            .contains(record.to_str().expect("UTF-8 fixture path"))
    );
    assert!(read_project_record(&home, id).is_err());
    assert_eq!(
        fs::read(record).expect("unchanged fixture record"),
        b"/first\n/second\n"
    );
    assert!(!data.join("run").exists());
}

#[test]
fn offline_init_publishes_both_discovery_files() {
    let scratch = tempfile::tempdir().expect("private fixture");
    let root = scratch.path().canonicalize().expect("fixture path");
    let project = root.join("project");
    fs::create_dir(&project).expect("fixture project");
    let home = root.join("daemons");
    let holder = Holder {
        kind: LockKind::Import,
        pid: std::process::id(),
        started_at: "2026-01-01T00:00:00Z".into(),
        binary_version: "fixture".into(),
        executable: "/fixture/orch".into(),
    };
    let result =
        init(&project, &home, None, true, &holder, scan_legacy_state).expect("offline init");
    assert!(result.created);
    assert!(!result.preapproval);
    assert_eq!(
        fs::read_to_string(project.join(".orch-project")).expect("init writes the pointer"),
        format!("{}\n", result.project_id)
    );
    assert_eq!(
        resolve_data_dir(None, &home, &result.project_id).expect("client reads init record"),
        result.data_dir
    );
    assert!(result.data_dir.join("run").is_dir());
    assert!(!result.data_dir.join("run/daemon.json").exists());
    assert!(!project.join(".orchestry/config.yml").exists());

    let repeat =
        init(&project, &home, None, false, &holder, scan_legacy_state).expect("verify prior init");
    assert!(!repeat.created);
    assert!(!repeat.preapproval);
    assert_eq!(repeat.data_dir, result.data_dir);
}
