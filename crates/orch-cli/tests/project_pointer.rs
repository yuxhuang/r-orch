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

fn cli(cwd: &std::path::Path, home: &std::path::Path) -> std::process::Command {
    let mut command = std::process::Command::new(env!("CARGO_BIN_EXE_orch"));
    command
        .env_clear()
        .env("HOME", home)
        .env("TMPDIR", home)
        .env("ORCH_TEST_SOCKET_ROOT", home)
        .env("ORCH_DATA_HOME", home)
        .current_dir(cwd);
    command
}

#[test]
fn unimported_project_gets_the_import_hint() {
    let temp = tempfile::tempdir().expect("private fixture");
    let project = temp.path().join("old-project");
    let state = project.join(".orchestry");
    fs::create_dir_all(&state).expect("invented legacy directory");
    fs::write(state.join("config.yml"), b"fixture: true\n").expect("invented legacy state");
    let result = cli(&project, temp.path())
        .args(["task", "list", "--invalid-flag"])
        .output()
        .expect("run the project gate");
    assert_eq!(result.status.code(), Some(3));
    assert!(String::from_utf8_lossy(&result.stderr).contains("orch import --dry-run"));
}

#[test]
fn a_pointer_that_is_not_one_project_id_is_refused_with_exit_2() {
    let temp = tempfile::tempdir().expect("private fixture");
    let project = temp.path().join("project");
    fs::create_dir(&project).expect("invented project");
    for bytes in [
        b"../../other\n".as_slice(),
        b"/other\n",
        b"nul\0\n",
        b"a/b\n",
        b"a\nb\n",
        &[b'x'; 65],
    ] {
        fs::write(project.join(".orch-project"), bytes).expect("invented pointer");
        let result = cli(&project, temp.path())
            .args(["task", "list"])
            .output()
            .expect("run the project gate");
        assert_eq!(result.status.code(), Some(2));
        assert!(String::from_utf8_lossy(&result.stderr).contains(".orch-project"));
    }
}

#[test]
fn client_finds_the_project_by_pointer() {
    let temp = tempfile::tempdir().expect("private fixture");
    let root = temp.path().canonicalize().expect("fixture path");
    let project = root.join("project");
    let state = project.join(".orchestry");
    let cwd = project.join("nested");
    let home = root.join("data-home");
    let data = root.join("data");
    fs::create_dir(&project).expect("invented project");
    DirBuilder::new()
        .mode(0o700)
        .create(&state)
        .expect("handshake identity");
    fs::create_dir(&cwd).expect("nested working directory");
    fs::write(project.join(".orch-project"), b"fixture\n").expect("invented pointer");
    fs::write(state.join("daemon.json"), b"legacy bytes").expect("legacy record canary");
    DirBuilder::new()
        .mode(0o700)
        .create(&data)
        .expect("private data directory");
    let run = data.join("run");
    DirBuilder::new()
        .mode(0o700)
        .create(&run)
        .expect("private run directory");
    write_project_record(&home, "fixture", &data).expect("project record");

    let invoke = || {
        cli(&cwd, &home)
            .args(["task", "list"])
            .output()
            .expect("run offline client")
    };
    let result = invoke();
    assert_eq!(result.status.code(), Some(7));
    assert!(String::from_utf8_lossy(&result.stderr).contains("no daemon.json"));

    use std::io::Write;
    use std::os::unix::fs::OpenOptionsExt;
    fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(run.join("daemon.json"))
        .expect("fixture discovery record")
        .write_all(b"bad native bytes")
        .expect("malformed record");
    let result = invoke();
    assert_eq!(result.status.code(), Some(7));
    assert!(
        String::from_utf8_lossy(&result.stderr).contains("daemon.json failed its safety checks")
    );
    assert_eq!(
        fs::read(state.join("daemon.json")).expect("untouched canary"),
        b"legacy bytes"
    );
}

#[test]
#[cfg(target_os = "linux")]
fn cli_init_publishes_only_offline_state_and_discloses_the_policy() {
    let temp = tempfile::tempdir().expect("private fixture");
    let project = temp.path().join("work");
    fs::create_dir(&project).expect("invented project");
    let home = temp.path().join("home");
    let destination = temp.path().join("sqlite");
    let result = cli(&project, &home)
        .env("ORCH_TASK_ID", "tsk_fixture")
        .env("ORCH_DATA_DIR", &destination)
        .args(["init", "--adapter", "shell", "--prompt-mode", "eco"])
        .output()
        .expect("run offline init");
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
    let output = String::from_utf8_lossy(&result.stdout);
    assert!(output.contains("Preapproval is off. Only the owner can turn it on."));
    let pointer = fs::read_to_string(project.join(".orch-project")).expect("project pointer");
    let id = pointer.strip_suffix('\n').expect("pointer newline");
    assert_eq!(
        resolve_data_dir(None, &home, id).expect("published project record"),
        destination,
    );
    assert!(destination.join("orch.db").is_file());
    assert_eq!(
        fs::read_dir(destination.join("run"))
            .expect("run directory")
            .count(),
        0
    );
    let state = project.join(".orchestry");
    let mut names = fs::read_dir(&state)
        .expect("state directory")
        .map(|entry| entry.expect("state entry").file_name())
        .collect::<Vec<_>>();
    names.sort();
    assert_eq!(names, [".gitignore", "workspace-exclude"]);
    let authored = state.join("workspace-exclude");
    fs::write(&authored, b"the owner edited it\n").expect("edit authored file");

    let repeat = cli(&project, &home)
        .args(["init", "--adapter", "shell"])
        .output()
        .expect("verify initialized project from its record");
    assert!(
        repeat.status.success(),
        "{}",
        String::from_utf8_lossy(&repeat.stderr)
    );
    let output = String::from_utf8_lossy(&repeat.stdout);
    assert!(output.contains("Already initialized"));
    assert!(!output.contains("implicit trust"));
    assert_eq!(
        fs::read(authored).expect("authored file"),
        b"the owner edited it\n"
    );

    let owner_project = temp.path().join("owner");
    fs::create_dir(&owner_project).expect("invented owner project");
    let owner = cli(&owner_project, &home)
        .args(["init", "--adapter", "shell"])
        .output()
        .expect("run offline owner init");
    assert!(
        owner.status.success(),
        "{}",
        String::from_utf8_lossy(&owner.stderr)
    );
    assert!(
        String::from_utf8_lossy(&owner.stdout)
            .contains("Preapproval is implicit trust of the agents")
    );
}

#[test]
#[cfg(target_os = "linux")]
fn cli_init_refuses_a_link_at_an_authored_file_before_creation() {
    let temp = tempfile::tempdir().expect("private fixture");
    let project = temp.path().join("work");
    let state = project.join(".orchestry");
    fs::create_dir_all(&state).expect("invented project");
    let outside = temp.path().join("outside");
    fs::write(&outside, b"outside canary").expect("write canary");
    let link = state.join("workspace-exclude");
    std::os::unix::fs::symlink(&outside, &link).expect("plant authored file link");
    let home = temp.path().join("home");
    let result = cli(&project, &home)
        .args(["init", "--adapter", "shell"])
        .output()
        .expect("run offline init");
    assert_eq!(result.status.code(), Some(2));
    assert!(String::from_utf8_lossy(&result.stderr).contains("workspace-exclude"));
    assert_eq!(fs::read_link(link).expect("link retained"), outside);
    assert_eq!(
        fs::read(outside).expect("canary retained"),
        b"outside canary"
    );
    assert!(!home.exists());
    assert!(!project.join(".orch-project").exists());
    assert!(!state.join(".gitignore").exists());
}
