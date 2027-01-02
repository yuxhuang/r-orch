//! Synthetic command-level import completion and unfinished recovery contracts.
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::fs;
use std::path::Path;
use std::process::{Command, Output};

// This fixture has no config.yml. Frozen preflight defaults contribute 17
// settings: project (2), agent (7), task (2), scheduling (3), prompt (1),
// peer (2), including optional nulls. No agent limit is set, so there is no
// run_cap row (T21-O1); the inert legacy.config row adds one, and the fixture
// has one template.
const DEFAULT_CONFIG_ROWS: usize = 18;
const FIXTURE_ROWS: usize = DEFAULT_CONFIG_ROWS + 1;
// Completion provenance is not an imported source entity. Even an absent
// state.json has one signed manifest row, hashing the empty source bytes.
const STATE_MANIFEST_ROWS: usize = 1;

fn assert_fixture_manifest(rows: &serde_json::Value, templates: &[(&str, &str)]) {
    let config_hash = format!("{:x}", Sha256::digest(b"missing config.yml"));
    let mut expected = Vec::new();
    for key in [
        "project.name",
        "project.description",
        "defaults.agent.adapter",
        "defaults.agent.approval_policy",
        "defaults.agent.max_turns",
        "defaults.agent.timeout_ms",
        "defaults.agent.stall_timeout_ms",
        "defaults.agent.workspace_mode",
        "defaults.agent.prompt_mode",
        "defaults.task.max_attempts",
        "defaults.task.priority",
        "scheduling.poll_interval_ms",
        "scheduling.retry_base_delay_ms",
        "scheduling.retry_max_delay_ms",
        "prompt",
        "peer.name",
        "peer.listen",
        "legacy.config",
    ] {
        expected.push(serde_json::json!(["config", key, config_hash]));
    }
    expected.push(serde_json::json!([
        "state",
        "state.json",
        format!("{:x}", Sha256::digest(b""))
    ]));
    for (name, body) in templates {
        expected.push(serde_json::json!([
            "template",
            name,
            format!("{:x}", Sha256::digest(body.as_bytes()))
        ]));
    }
    let mut actual = rows.as_array().unwrap().clone();
    expected.sort_by_key(serde_json::Value::to_string);
    actual.sort_by_key(serde_json::Value::to_string);
    assert_eq!(actual, expected);
}

fn run(root: &Path, args: &[&str]) -> Output {
    run_at_home(root, args, &root.join("data"))
}
fn run_at_home(root: &Path, args: &[&str], data_home: &Path) -> Output {
    let output = command_at_home(root, args, data_home, None)
        .output()
        .unwrap();
    if output.status.success() {
        let value: Value = serde_json::from_slice(&output.stdout).unwrap();
        assert_eq!(value["exit_code"], 0);
        assert_eq!(value["unfinished"], false);
    }
    output
}
fn command_at_home(
    root: &Path,
    args: &[&str],
    data_home: &Path,
    global_args: Option<&[&str]>,
) -> Command {
    let source = root.join("source");
    let mut command = Command::new(env!("CARGO_BIN_EXE_orch"));
    command
        .env_clear()
        .env("HOME", root.join("home"))
        .env("TMPDIR", root)
        .env("XDG_CONFIG_HOME", root.join("xdg"))
        .env("XDG_CACHE_HOME", root.join("xdg"))
        .env("XDG_RUNTIME_DIR", root.join("run"))
        .env("ORCHESTRY_GLOBAL_CONFIG_PATH", root.join("global.yml"))
        .env("ORCH_DATA_HOME", data_home)
        .env("ORCH_SOCKET", root.join("socket"))
        .current_dir(root);
    if let Some(global_args) = global_args {
        command.args(global_args).args(["import", "--from"]);
    } else {
        command.args(["--json", "import", "--from"]);
    }
    command.arg(source).args(args);
    command
}
// Stop the real importer at its final transaction. All retained rows and the
// unfinished marker are produced by the importer, including its source baseline.
// This fixture deliberately does not manufacture a completed import then erase it.
fn unfinished(root: &Path, args: &[&str]) -> Value {
    let destination = root
        .join("data")
        .join(orch_infra::data_dir::paths::default_name(&root.join("source")).unwrap());
    unfinished_at(root, &destination, || {
        let mut arguments = args.to_vec();
        arguments.push("--resume");
        let output = run(root, &arguments);
        assert_eq!(output.status.code(), Some(1), "{output:?}");
        serde_json::from_slice(&output.stdout).unwrap()
    })
}

fn unfinished_at(root: &Path, destination: &Path, import: impl FnOnce() -> Value) -> Value {
    // The final transaction, after the project record is published.
    stopped_at(
        root,
        destination,
        "BEFORE DELETE ON daemon_config WHEN OLD.key LIKE 'import:%'",
        "completion transaction did not confirm success; retry with --resume",
        import,
    )
}

fn stopped_at(
    root: &Path,
    destination: &Path,
    event: &str,
    detail: &str,
    import: impl FnOnce() -> Value,
) -> Value {
    let destination = destination.to_owned();
    std::thread::spawn(move || {
        tokio::runtime::Runtime::new().unwrap().block_on(async {
            use orch_infra::data_dir::{DataDir, Holder, LockKind};
            use orch_infra::sqlite::{SqliteStorage, StorageOptions};
            use std::os::unix::fs::PermissionsExt;
            let data_home = destination.parent().unwrap();
            fs::create_dir_all(data_home).unwrap();
            fs::set_permissions(data_home, fs::Permissions::from_mode(0o700)).unwrap();
            let data = std::sync::Arc::new(DataDir::acquire(&destination, &Holder {
                kind: LockKind::Import,
                pid: std::process::id(),
                started_at: "synthetic".into(),
                binary_version: "test".into(),
                executable: "unfinished import fixture".into(),
            }).unwrap());
            SqliteStorage::open(data, StorageOptions::default()).unwrap().close().await.unwrap();
            destination.join("orch.db")
        })
    }).join().map(|database| {
        let sql = |statement: &str| {
            let output = Command::new("/usr/bin/python3").env_clear()
                .env("HOME", root.join("home")).env("TMPDIR", root)
                .args(["-I", "-c", "import sqlite3,sys;c=sqlite3.connect(sys.argv[1]);c.executescript(sys.argv[2]);c.commit()"])
                .arg(&database).arg(statement).output().unwrap();
            assert!(output.status.success(), "{output:?}");
        };
        sql(&format!("CREATE TRIGGER hold_import {event} BEGIN SELECT RAISE(ABORT,'synthetic interruption'); END"));
        let result = import();
        assert_eq!(result["unfinished"], true, "{result}");
        assert_eq!(result["detail"], detail, "fixture must reach its stop");
        sql("DROP TRIGGER hold_import");
        result
    }).unwrap()
}

fn fixture() -> tempfile::TempDir {
    let root = tempfile::tempdir().unwrap();
    std::fs::create_dir_all(root.path().join("source/.orchestry/templates")).unwrap();
    std::fs::write(
        root.path().join("source/.orchestry/templates/.md"),
        "synthetic body",
    )
    .unwrap();
    root
}

fn assert_early_import_refusal(
    command: &mut Command,
    root: &Path,
    case: &str,
    stdout: &[u8],
    stderr: &[u8],
) {
    let output = command.output().expect("run the isolated offline import");
    assert_eq!(output.status.code(), Some(2), "{case}: {output:?}");
    assert_eq!(output.stdout.as_slice(), stdout, "{case}: {output:?}");
    assert_eq!(output.stderr.as_slice(), stderr, "{case}: {output:?}");
    assert!(
        fs::read_dir(root)
            .expect("inspect the isolated import root after refusal")
            .next()
            .is_none(),
        "{case}: the import created an entry in its empty root"
    );
}

#[test]
fn import_refuses_agent_context_before_accessing_source_or_destination() {
    const OFFLINE_JSON: &str = concat!(
        r#"{"preflight":null,"imported":0,"unfinished":false,"procedural_exclusion":false,"#,
        r#""detail":"import is an owner-only offline operation","exit_code":2}"#,
        "\n",
    );
    let offline_text = format!("import is an owner-only offline operation\n{OFFLINE_JSON}");
    for (flags, marker) in [
        (&["--agent", "synthetic-agent"][..], None),
        (&[][..], Some(("ORCH_TASK_ID", "synthetic-task"))),
        (&[][..], Some(("ORCH_AGENT_ID", "synthetic-agent"))),
        (&[][..], Some(("ORCH_TASK_ID", ""))),
        (&[][..], Some(("ORCH_AGENT_ID", ""))),
    ] {
        for mode in [&[][..], &["--dry-run"], &["--resume"]] {
            for json in [false, true] {
                let root = tempfile::tempdir().expect("create the agent refusal project");
                let root = root.path();
                let mut global_args = flags.to_vec();
                if json {
                    global_args.push("--json");
                }
                // Reaching source canonicalization would report "cannot resolve source project".
                let mut command =
                    command_at_home(root, mode, &root.join("data"), Some(&global_args));
                command.env("ORCH_DATA_DIR", root.join("destination"));
                let (stdout, stderr): (&[u8], &[u8]) = if let Some((name, value)) = marker {
                    command.env(name, value);
                    let rendered = if json {
                        OFFLINE_JSON
                    } else {
                        offline_text.as_str()
                    };
                    (rendered.as_bytes(), b"")
                } else {
                    (b"", b"import is owner-only\n")
                };
                let case = format!("{mode:?}, json={json}, flags={flags:?}, marker={marker:?}");
                assert_early_import_refusal(&mut command, root, &case, stdout, stderr);
            }
        }
    }
}

#[test]
fn import_preserves_memory_option_and_home_refusal_precedence() {
    for mode in [&[][..], &["--dry-run"], &["--resume"]] {
        for (repeat_limit, missing_home, stderr) in [
            (
                true,
                false,
                &b"--memory-limit-bytes cannot be used multiple times\n"[..],
            ),
            (
                true,
                true,
                &b"--memory-limit-bytes cannot be used multiple times\n"[..],
            ),
            (false, true, &b"import needs HOME or ORCH_DATA_HOME\n"[..]),
        ] {
            for explicit_flag in [false, true] {
                let root = tempfile::tempdir().expect("create the diagnostic precedence project");
                let root = root.path();
                let mut command = if explicit_flag {
                    command_at_home(
                        root,
                        mode,
                        &root.join("data"),
                        Some(&["--agent", "synthetic-agent", "--json"]),
                    )
                } else {
                    let mut command = command_at_home(root, mode, &root.join("data"), None);
                    command.env("ORCH_TASK_ID", "synthetic-task");
                    command
                };
                if missing_home {
                    command.env_remove("HOME").env_remove("ORCH_DATA_HOME");
                }
                if repeat_limit {
                    command.args(["--memory-limit-bytes=4096", "--memory-limit-bytes=4096"]);
                }
                let case = format!(
                    "{mode:?}, flag={explicit_flag}, repeat={repeat_limit}, no_home={missing_home}"
                );
                assert_early_import_refusal(&mut command, root, &case, b"", stderr);
            }
        }
    }
}

#[test]
fn dry_run_is_reachable_without_a_daemon_and_creates_nothing() {
    let root = fixture();
    let output = run(root.path(), &["--dry-run"]);
    assert!(output.status.success(), "{output:?}");
    let value: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(value["preflight"]["counts"]["templates"], 1);
    assert_eq!(value["imported"], 0);
    assert!(!root.path().join("data").exists());
    assert!(!root.path().join("source/.orch-project").exists());
    assert!(
        !root
            .path()
            .join("source/.orchestry/.daemon-owner.lock")
            .exists()
    );
}
#[test]
fn non_utf8_template_is_prewrite_refusal_for_both_modes() {
    let root = fixture();
    std::fs::write(root.path().join("source/.orchestry/templates/.md"), [0xff]).unwrap();
    for args in [&["--dry-run"][..], &[][..]] {
        let output = run(root.path(), args);
        assert_eq!(output.status.code(), Some(2), "{output:?}");
        let value: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
        assert_eq!(value["preflight"]["refusals"]["listed"][0]["rule"], "utf8");
        assert!(!root.path().join("data").exists());
    }
}
#[test]
fn native_template_import_completes_and_replay_preserves_rows() {
    let root = fixture();
    let output = run(root.path(), &[]);
    assert_eq!(output.status.code(), Some(0), "{output:?}");
    let value: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(value["exit_code"], 0);
    assert_eq!(value["imported"], FIXTURE_ROWS);
    assert_eq!(value["unfinished"], false);
    let before = logical(root.path());
    let output = run(root.path(), &["--resume"]);
    assert_eq!(output.status.code(), Some(0), "{output:?}");
    let value: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(value["exit_code"], 0);
    assert_eq!(value["imported"], 0);
    assert_eq!(value["unfinished"], false);
    assert!(value["preflight"].is_null());
    assert_eq!(logical(root.path()), before);
    assert!(root.path().join("source/.orch-project").exists());
    assert_eq!(
        fs::read(root.path().join("source/.orchestry/templates/.md")).unwrap(),
        b"synthetic body"
    );
}

// T21-O1: the steps of the RUNBOOK and of the refusal, followed after a stop before
// the project record is published and after one that left it behind.
#[test]
fn written_agent_limit_recovery_finishes_after_an_early_and_a_late_stop() {
    use std::os::unix::fs::PermissionsExt;
    for late in [false, true] {
        let root = fixture();
        let config = root.path().join("source/.orchestry/config.yml");
        fs::write(&config, "scheduling: {max_concurrent_agents: 2}\n").unwrap();
        let data_home = root.path().join("data");
        let name = orch_infra::data_dir::paths::default_name(&root.path().join("source")).unwrap();
        let old = data_home.join(&name);
        let record = data_home
            .join("projects")
            .join(format!("{:x}", Sha256::digest(name.as_bytes())));
        if late {
            unfinished(root.path(), &[]);
        } else {
            stopped_at(
                root.path(),
                &old,
                // The first setting after the agent limit is stored.
                "BEFORE INSERT ON project_config WHEN EXISTS(SELECT 1 FROM project_config WHERE key='run_cap')",
                "native batch did not confirm success; import unfinished, no automatic retry",
                || serde_json::from_slice(&run(root.path(), &["--resume"]).stdout).unwrap(),
            );
        }
        assert_eq!(record.exists(), late);
        // The trigger of the refusal: the limit leaves the source after the stop.
        fs::remove_file(&config).unwrap();

        for args in [&["--resume", "--dry-run"][..], &["--resume"][..]] {
            let output = run(root.path(), args);
            assert_eq!(output.status.code(), Some(2), "{output:?}");
            let value: Value = serde_json::from_slice(&output.stdout).unwrap();
            let detail = value["detail"].as_str().unwrap();
            assert!(detail.contains("without --resume"), "{detail}");
            assert!(detail.contains("ORCH_DATA_DIR"), "{detail}");
            assert_eq!(detail.contains("ORCH_DATA_HOME"), late, "{detail}");
            assert!(!detail.contains("--data-dir"), "{detail}");
        }

        let new = root.path().join("new");
        fs::create_dir(&new).unwrap();
        fs::set_permissions(&new, fs::Permissions::from_mode(0o700)).unwrap();
        let destination = new.join("destination");
        let home = if late {
            // The record names the old destination, so a new one alone is refused.
            let output = command_at_home(root.path(), &[], &data_home, None)
                .env("ORCH_DATA_DIR", &destination)
                .output()
                .unwrap();
            assert_eq!(output.status.code(), Some(2), "{output:?}");
            let value: Value = serde_json::from_slice(&output.stdout).unwrap();
            assert_eq!(
                value["detail"],
                "project record conflicts with the import destination"
            );
            assert!(!destination.exists());
            new.join("home")
        } else {
            data_home.clone()
        };
        // Dry run, import, and a later replay with the same two settings.
        for args in [&["--dry-run"][..], &[][..], &["--resume"][..]] {
            let output = command_at_home(root.path(), args, &home, None)
                .env("ORCH_DATA_DIR", &destination)
                .output()
                .unwrap();
            assert_eq!(output.status.code(), Some(0), "{late} {args:?}: {output:?}");
            let value: Value = serde_json::from_slice(&output.stdout).unwrap();
            assert_eq!(value["unfinished"], false, "{value}");
        }
        assert!(root.path().join("source/.orch-project").exists());
        assert!(old.join("orch.db").is_file(), "the old destination is kept");
    }
}

#[test]
fn refused_resume_and_dry_run_leave_existing_destination_bytes_unchanged() {
    let root = fixture();
    unfinished(root.path(), &[]);
    let data = std::fs::read_dir(root.path().join("data"))
        .unwrap()
        .map(|e| e.unwrap().path())
        .find(|p| p.join("orch.db").is_file())
        .unwrap();
    let lock = data.join("orch.lock");
    let bytes = std::fs::read(&lock).unwrap();
    std::fs::write(root.path().join("source/.orchestry/templates/.md"), [0xff]).unwrap();
    for args in [&["--resume", "--dry-run"][..], &["--resume"][..]] {
        let output = run(root.path(), args);
        assert_eq!(output.status.code(), Some(2), "{output:?}");
        assert_eq!(
            std::fs::read(&lock).unwrap(),
            bytes,
            "preflight must not rewrite existing holder bytes"
        );
        let value: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
        assert_eq!(
            value["preflight"]["refusals"]["listed"][0]["rule"], "utf8",
            "resume must run preflight under a read-only destination guard"
        );
    }
}

#[test]
fn held_legacy_guard_refuses_without_changing_it() {
    use nix::fcntl::{Flock, FlockArg};
    use std::os::unix::fs::MetadataExt;
    let root = fixture();
    let path = root.path().join("source/.orchestry/.daemon-owner.lock");
    std::fs::write(&path, "legacy holder\n").unwrap();
    let before = std::fs::metadata(&path).unwrap();
    let _guard = Flock::lock(
        std::fs::File::open(&path).unwrap(),
        FlockArg::LockExclusiveNonblock,
    )
    .unwrap();
    let output = run(root.path(), &["--dry-run"]);
    assert_eq!(output.status.code(), Some(2), "{output:?}");
    assert_eq!(std::fs::read(&path).unwrap(), b"legacy holder\n");
    let after = std::fs::metadata(&path).unwrap();
    assert_eq!(
        (
            before.dev(),
            before.ino(),
            before.ctime(),
            before.ctime_nsec(),
            before.mode()
        ),
        (
            after.dev(),
            after.ino(),
            after.ctime(),
            after.ctime_nsec(),
            after.mode()
        )
    );
    assert!(!root.path().join("data").exists());
}

#[test]
fn absent_guard_fallback_refuses_a_live_socket_without_creating_a_lock() {
    let root = fixture();
    let _listener = std::os::unix::net::UnixListener::bind(root.path().join("socket")).unwrap();
    let output = run(root.path(), &["--dry-run"]);
    assert_eq!(output.status.code(), Some(2), "{output:?}");
    assert!(
        !root
            .path()
            .join("source/.orchestry/.daemon-owner.lock")
            .exists()
    );
    assert!(!root.path().join("data").exists());
}

#[test]
fn whole_source_refusals_match_for_dry_run_and_writer() {
    let root = fixture();
    std::fs::write(root.path().join("source/.orchestry/config.yml"), "null").unwrap();
    let dry = run(root.path(), &["--dry-run"]);
    let writer = run(root.path(), &[]);
    assert_eq!(dry.status.code(), Some(2), "{dry:?}");
    assert_eq!(writer.status.code(), Some(2), "{writer:?}");
    let dry: serde_json::Value = serde_json::from_slice(&dry.stdout).unwrap();
    let writer: serde_json::Value = serde_json::from_slice(&writer.stdout).unwrap();
    assert_eq!(dry["preflight"], writer["preflight"]);
    assert_eq!(
        dry["preflight"]["refusals"]["listed"][0]["path"],
        ".orchestry/config.yml"
    );
    assert!(!root.path().join("data").exists());
}

// `orch import` has no archive route yet: a regular file gets the directory
// importer's refusal.
#[test]
fn a_regular_file_source_is_refused_as_no_source_directory_and_writes_nothing() {
    let root = tempfile::tempdir().expect("create the regular source project");
    let root = root.path();
    std::fs::write(root.join("source"), b"synthetic archive bytes")
        .expect("write the regular file");
    let before = snapshot(root);
    let document = concat!(
        r#"{"preflight":null,"imported":0,"unfinished":false,"procedural_exclusion":false,"#,
        r#""detail":"cannot open source directory","exit_code":2}"#,
        "\n",
    );
    let text = format!("cannot open source directory\n{document}");
    for (global_args, expected) in [(None, document), (Some(&[][..]), text.as_str())] {
        let output = command_at_home(root, &[], &root.join("data"), global_args)
            .output()
            .expect("run the isolated offline import");
        assert_eq!(output.status.code(), Some(2), "{output:?}");
        assert_eq!(output.stdout.as_slice(), expected.as_bytes(), "{output:?}");
        assert!(output.stderr.is_empty(), "{output:?}");
        assert_eq!(snapshot(root), before, "the import wrote something");
    }
}

#[test]
fn missing_destination_below_a_source_alias_is_refused_before_creation() {
    let root = fixture();
    std::fs::create_dir(root.path().join("source/ordinary")).unwrap();
    std::os::unix::fs::symlink(root.path().join("source"), root.path().join("alias")).unwrap();
    let output = run_at_home(
        root.path(),
        &[],
        &root.path().join("alias/ordinary/new-data-home"),
    );
    assert_eq!(output.status.code(), Some(2), "{output:?}");
    assert!(!root.path().join("source/ordinary/new-data-home").exists());
}

// Capture bytes and non-access-time metadata; retain the O_NOATIME observer.
// Ordinary source or destination reads may advance atime (ADR 0025).
#[cfg(target_os = "linux")]
type Snapshot = std::collections::BTreeMap<std::path::PathBuf, (Vec<u8>, Vec<i128>)>;
fn snapshot(root: &Path) -> std::collections::BTreeMap<std::path::PathBuf, (Vec<u8>, Vec<i128>)> {
    use std::io::Read;
    use std::os::unix::fs::{MetadataExt, OpenOptionsExt};
    fn walk(
        base: &Path,
        path: &Path,
        out: &mut std::collections::BTreeMap<std::path::PathBuf, (Vec<u8>, Vec<i128>)>,
    ) {
        let mut bytes = Vec::new();
        if std::fs::symlink_metadata(path).unwrap().is_dir() {
            use std::os::unix::ffi::OsStrExt;
            let fd = std::fs::OpenOptions::new()
                .read(true)
                .custom_flags(nix::libc::O_NOATIME | nix::libc::O_NOFOLLOW | nix::libc::O_DIRECTORY)
                .open(path)
                .unwrap();
            // Enumerate this open description itself: reopening the path (or
            // /proc/self/fd) would lose O_NOATIME on the directory reader.
            let mut dir = nix::dir::Dir::from_fd(fd.into()).unwrap();
            for entry in dir.iter() {
                let entry = entry.unwrap();
                let name = std::ffi::OsStr::from_bytes(entry.file_name().to_bytes());
                if name != "." && name != ".." {
                    walk(base, &path.join(name), out);
                }
            }
        } else {
            std::fs::OpenOptions::new()
                .read(true)
                .custom_flags(nix::libc::O_NOATIME | nix::libc::O_NOFOLLOW)
                .open(path)
                .unwrap()
                .read_to_end(&mut bytes)
                .unwrap();
        }
        let m = std::fs::symlink_metadata(path).unwrap();
        let meta = vec![
            m.dev() as i128,
            m.ino() as i128,
            m.mode() as i128,
            m.nlink() as i128,
            m.uid() as i128,
            m.gid() as i128,
            m.size() as i128,
            m.mtime() as i128,
            m.mtime_nsec() as i128,
            m.ctime() as i128,
            m.ctime_nsec() as i128,
        ];
        out.insert(path.strip_prefix(base).unwrap().to_owned(), (bytes, meta));
    }
    let mut out = std::collections::BTreeMap::new();
    walk(root, root, &mut out);
    out
}

// Fixture prerequisite (issue 567): the access-time assertions below prove
// something only on a mount where a plain read advances a stale atime (strictatime,
// or relatime with atime older than mtime). A noatime mount leaves atime alone, so
// probe the mount with the same kind of read and say so, instead of failing there
// or silently asserting nothing. The snapshot equality itself holds either way.
#[cfg(target_os = "linux")]
fn plain_read_advances_stale_atime() -> bool {
    use std::os::unix::fs::MetadataExt;
    use std::time::{Duration, SystemTime};
    let dir = tempfile::tempdir().unwrap();
    let probe = dir.path().join("probe");
    std::fs::write(&probe, b"x").unwrap();
    std::fs::File::open(&probe)
        .unwrap()
        .set_times(
            std::fs::FileTimes::new().set_accessed(SystemTime::UNIX_EPOCH + Duration::from_secs(1)),
        )
        .unwrap();
    assert_eq!(std::fs::read(&probe).unwrap(), b"x");
    std::fs::metadata(&probe).unwrap().atime() != 1
}

// An unrelated reader may advance atime without changing the import destination.
#[test]
#[cfg(target_os = "linux")]
fn destination_snapshot_allows_access_time_changes_but_preserves_write_times() {
    use std::os::unix::fs::MetadataExt;
    use std::time::{Duration, SystemTime};
    let root = tempfile::tempdir().unwrap();
    let payload = root.path().join("payload");
    std::fs::write(&payload, [0, 255, 1, 2]).unwrap();
    for path in [root.path(), payload.as_path()] {
        std::fs::File::open(path)
            .unwrap()
            .set_times(
                std::fs::FileTimes::new()
                    .set_accessed(SystemTime::UNIX_EPOCH + Duration::from_secs(1)),
            )
            .unwrap();
    }
    let before = snapshot(root.path());
    std::fs::read_dir(root.path()).unwrap().count();
    assert_eq!(std::fs::read(&payload).unwrap(), [0, 255, 1, 2]);
    if plain_read_advances_stale_atime() {
        for path in [root.path(), payload.as_path()] {
            assert_ne!(std::fs::metadata(path).unwrap().atime(), 1);
        }
    } else {
        eprintln!(
            "note: this mount does not advance a stale atime on read; the advance cannot be shown here"
        );
    }
    assert_eq!(snapshot(root.path()), before);
}

// Issue 567: the snapshot helper must record every write-time field on its own.
// Dropping mtime, mtime_nsec, ctime or ctime_nsec used to leave every importer
// test green, because the importers only ever make an allowed access-time
// change. The expectation comes from an independent stat, in the helper's
// documented slot order (device, inode, mode, links, uid, gid, size, mtime,
// mtime_nsec, ctime, ctime_nsec); the settable modification time gets distinct
// seconds and subseconds so no two slots can alias.
#[test]
fn snapshot_records_each_write_time_field_in_its_own_slot() {
    use std::os::unix::fs::MetadataExt;
    use std::time::{Duration, SystemTime};
    let root = tempfile::tempdir().unwrap();
    let file = root.path().join("payload");
    std::fs::write(&file, b"x").unwrap();
    std::fs::File::open(&file)
        .unwrap()
        .set_times(
            std::fs::FileTimes::new()
                .set_modified(SystemTime::UNIX_EPOCH + Duration::new(1_000_000_001, 123_456_789)),
        )
        .unwrap();
    let m = std::fs::symlink_metadata(&file).unwrap();
    let expected: Vec<i128> = vec![
        m.dev() as i128,
        m.ino() as i128,
        m.mode() as i128,
        m.nlink() as i128,
        m.uid() as i128,
        m.gid() as i128,
        m.size() as i128,
        1_000_000_001,
        123_456_789,
        m.ctime() as i128,
        m.ctime_nsec() as i128,
    ];
    assert_eq!(
        snapshot(root.path())[Path::new("payload")].1.clone(),
        expected
    );
}

// A write-time change must surface in its own slot: modification seconds and
// subseconds move one at a time, and a change-time-only inode change (the same
// mode applied again) must reach the snapshot too.
#[test]
fn snapshot_reports_modification_and_change_time_changes_in_their_own_slots() {
    use std::os::unix::fs::MetadataExt;
    use std::time::{Duration, Instant, SystemTime};
    const MTIME: usize = 7;
    const MTIME_NSEC: usize = 8;
    const CTIME: usize = 9;
    const CTIME_NSEC: usize = 10;
    let root = tempfile::tempdir().unwrap();
    let file = root.path().join("payload");
    std::fs::write(&file, b"x").unwrap();
    let set_mtime = |secs: u64, nanos: u32| {
        std::fs::File::open(&file)
            .unwrap()
            .set_times(
                std::fs::FileTimes::new()
                    .set_modified(SystemTime::UNIX_EPOCH + Duration::new(secs, nanos)),
            )
            .unwrap();
    };
    let slots = || snapshot(root.path())[Path::new("payload")].1.clone();
    let changed = |before: &[i128], after: &[i128]| -> Vec<usize> {
        assert_eq!(before.len(), after.len(), "snapshot slot count changed");
        (0..before.len())
            .filter(|&i| before[i] != after[i])
            .collect()
    };
    set_mtime(1_000_000_000, 5);
    let base = slots();
    set_mtime(1_000_000_001, 5);
    let seconds = slots();
    assert!(
        changed(&base, &seconds).contains(&MTIME),
        "a modification-time seconds change is not recorded"
    );
    assert!(!changed(&base, &seconds).contains(&MTIME_NSEC));
    set_mtime(1_000_000_001, 6);
    let subseconds = slots();
    assert!(
        changed(&seconds, &subseconds).contains(&MTIME_NSEC),
        "a modification-time subsecond change is not recorded"
    );
    assert!(!changed(&seconds, &subseconds).contains(&MTIME));
    // Re-applying the same mode moves only the inode change time. A coarse
    // kernel clock can give two quick changes one timestamp, so repeat the
    // change (no sleep) until the change time moves.
    let mode = std::fs::metadata(&file).unwrap().permissions();
    let before = std::fs::symlink_metadata(&file).unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        std::fs::set_permissions(&file, mode.clone()).unwrap();
        let now = std::fs::symlink_metadata(&file).unwrap();
        if (now.ctime(), now.ctime_nsec()) != (before.ctime(), before.ctime_nsec()) {
            break;
        }
        assert!(Instant::now() < deadline, "change time never advanced");
    }
    let moved = changed(&subseconds, &slots());
    assert!(
        !moved.is_empty(),
        "a change-time-only inode change is not recorded"
    );
    assert!(
        moved.iter().all(|slot| [CTIME, CTIME_NSEC].contains(slot)),
        "only change-time slots may move, moved {moved:?}"
    );
}

// Stale atime makes an ordinary read observable even on relatime. The
// atime comparison tests the snapshot observer. CLI refusal comparisons
// cover write metadata, bytes, inventory and rows under ADR 0025.
#[test]
#[cfg(target_os = "linux")]
fn snapshots_and_cli_refusals_preserve_old_destination_directory_and_file_timestamps() {
    // An incidental reader can consume the stale atime even before the
    // observer starts. Require one complete stale-atime witness, allowing
    // a bounded number of fresh fixtures without restoring timestamps.
    for attempt in 1..=3 {
        if check_seeded_destination(attempt) {
            return;
        }
    }
    panic!("snapshot failed to preserve stale access times on three fresh fixtures");
}

#[cfg(target_os = "linux")]
fn check_seeded_destination(attempt: usize) -> bool {
    use std::os::unix::fs::{MetadataExt, OpenOptionsExt};
    use std::time::{Duration, SystemTime};

    const OLD_ATIME: Duration = Duration::new(946_684_800, 123_456_789);
    const OLD_MTIME: Duration = Duration::new(946_684_801, 987_654_321);

    fn times(path: &Path) -> ([i64; 2], [i64; 4]) {
        let m = std::fs::symlink_metadata(path).expect("stat observer fixture");
        (
            [m.atime(), m.atime_nsec()],
            [m.mtime(), m.mtime_nsec(), m.ctime(), m.ctime_nsec()],
        )
    }

    fn seed(path: &Path, paths: &mut Vec<std::path::PathBuf>) {
        if path.is_dir() {
            for entry in std::fs::read_dir(path).unwrap() {
                seed(&entry.unwrap().path(), paths);
            }
        }
        let file = std::fs::OpenOptions::new()
            .read(true)
            .custom_flags(nix::libc::O_NOATIME | nix::libc::O_NOFOLLOW)
            .open(path)
            .unwrap();
        file.set_times(
            std::fs::FileTimes::new()
                .set_accessed(SystemTime::UNIX_EPOCH + OLD_ATIME)
                .set_modified(SystemTime::UNIX_EPOCH + OLD_MTIME),
        )
        .unwrap();
        paths.push(path.to_owned());
    }

    let root = fixture();
    unfinished(root.path(), &[]);
    let data = root.path().join("data");
    let nested = database(root.path()).parent().unwrap().join("nested/child");
    std::fs::create_dir_all(&nested).unwrap();
    std::fs::write(nested.join("payload"), [0, 255, 1, 2]).unwrap();
    std::fs::write(nested.parent().unwrap().join("empty"), []).unwrap();
    std::fs::write(root.path().join("source/.orchestry/templates/.md"), [0xff]).unwrap();
    // Capture logical rows before seeding timestamps, so the SQLite observer
    // cannot mask a timestamp change by the file-only snapshot below.
    let rows = destination_snapshot(&data).1;
    let mut paths = Vec::new();
    seed(&data, &mut paths);
    // Stat every seeded object BEFORE the first snapshot: the observer must
    // not hide its own first read by recording metadata after enumeration.
    let before: Vec<_> = paths.iter().map(|path| times(path)).collect();
    for &(_, [mtime, mtime_nsec, _, _]) in &before {
        assert_eq!(
            (mtime, mtime_nsec),
            (
                OLD_MTIME.as_secs() as i64,
                i64::from(OLD_MTIME.subsec_nanos())
            )
        );
    }
    let first = snapshot(&data);
    assert_eq!(first.len(), paths.len());
    assert_eq!(
        first[nested.join("payload").strip_prefix(&data).unwrap()].0,
        [0, 255, 1, 2]
    );
    assert!(
        first[nested
            .parent()
            .unwrap()
            .join("empty")
            .strip_prefix(&data)
            .unwrap()]
        .0
        .is_empty()
    );
    let old_atime = [
        OLD_ATIME.as_secs() as i64,
        i64::from(OLD_ATIME.subsec_nanos()),
    ];
    let mut stale_atimes_preserved = true;
    let after: Vec<_> = paths.iter().map(|path| times(path)).collect();
    for (path, ((before_atime, before_write), (after_atime, after_write))) in
        paths.iter().zip(before.iter().zip(&after))
    {
        assert_eq!(
            after_write, before_write,
            "snapshot changed modification or change time on {path:?}"
        );
        if *before_atime != old_atime || after_atime != before_atime {
            eprintln!(
                "attempt {attempt}: atime on {path:?} was {before_atime:?} before the snapshot and {after_atime:?} after"
            );
            stale_atimes_preserved = false;
        }
    }
    assert_eq!(snapshot(&data), first);
    let destination_before = (first, rows);
    for args in [&["--resume", "--dry-run"][..], &["--resume"][..]] {
        let output = run(root.path(), args);
        assert_eq!(output.status.code(), Some(2), "{output:?}");
        // This still checks every unrelated file's write times and metadata,
        // along with every logical row; only exact WAL/SHM housekeeping differs.
        assert_destination_eq(destination_snapshot(&data), &destination_before, &data);
    }
    stale_atimes_preserved
}

#[test]
#[cfg(target_os = "linux")]
fn existing_dry_run_and_refusal_preserve_all_destination_bytes_metadata_and_inventory() {
    let root = fixture();
    unfinished(root.path(), &[]);
    let before = destination_snapshot(&root.path().join("data"));
    assert_eq!(
        run(root.path(), &["--resume", "--dry-run"]).status.code(),
        Some(0)
    );
    assert_destination_eq(
        destination_snapshot(&root.path().join("data")),
        &before,
        &root.path().join("data"),
    );
    std::fs::write(root.path().join("source/.orchestry/templates/.md"), [0xff]).unwrap();
    for args in [&["--resume", "--dry-run"][..], &["--resume"][..]] {
        assert_eq!(run(root.path(), args).status.code(), Some(2));
        assert_destination_eq(
            destination_snapshot(&root.path().join("data")),
            &before,
            &root.path().join("data"),
        );
    }
}

#[test]
#[cfg(target_os = "linux")]
fn source_bytes_inodes_modes_and_write_times_survive_dry_run_import_resume_and_refusal() {
    let root = fixture();
    fs::write(
        root.path().join("source/.orchestry/.daemon-owner.lock"),
        "synthetic legacy\n",
    )
    .unwrap();
    let before = snapshot(&root.path().join("source"));
    assert!(run(root.path(), &["--dry-run"]).status.success());
    assert_eq!(snapshot(&root.path().join("source")), before);
    unfinished(root.path(), &[]);
    assert_eq!(snapshot(&root.path().join("source")), before);
    unfinished(root.path(), &[]);
    assert_eq!(snapshot(&root.path().join("source")), before);
    fs::write(root.path().join("source/.orchestry/config.yml"), "null").unwrap();
    let injected = snapshot(&root.path().join("source"));
    for args in [&["--resume", "--dry-run"][..], &["--resume"][..]] {
        assert_eq!(run(root.path(), args).status.code(), Some(2));
        assert_eq!(snapshot(&root.path().join("source")), injected);
    }
}

#[test]
fn missing_data_home_parents_are_created_only_after_preflight() {
    let root = fixture();
    let home = root.path().join("missing/private/daemons");
    assert_eq!(
        run_at_home(root.path(), &["--dry-run"], &home)
            .status
            .code(),
        Some(0)
    );
    assert!(!root.path().join("missing").exists());
    let output = run_at_home(root.path(), &[], &home);
    assert_eq!(output.status.code(), Some(0), "{output:?}");
    assert!(home.is_dir());
    let value: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(value["imported"], FIXTURE_ROWS);
}

fn database(root: &Path) -> std::path::PathBuf {
    std::fs::read_dir(root.join("data"))
        .unwrap()
        .map(|e| e.unwrap().path())
        .find(|p| p.join("orch.db").is_file())
        .unwrap()
        .join("orch.db")
}
// Native SQL assertions and the real lock blocker use Linux's Python sqlite3
// without adding a CLI dependency or exposing a production database handle.
fn python(root: &Path) -> Command {
    let mut command = Command::new("python3");
    command
        .env_clear()
        .env("HOME", root.join("home"))
        .env("TMPDIR", root)
        .env("XDG_CONFIG_HOME", root.join("xdg"))
        .env("XDG_CACHE_HOME", root.join("xdg"))
        .env("XDG_RUNTIME_DIR", root.join("run"))
        .arg("-I");
    command
}
fn sql(root: &Path, script: &str) -> serde_json::Value {
    let output = python(root)
        .args(["-c", script])
        .arg(database(root))
        .output()
        .expect("Linux importer tests require Python 3 with sqlite3");
    assert!(output.status.success(), "{output:?}");
    serde_json::from_slice(&output.stdout).unwrap()
}
fn logical(root: &Path) -> serde_json::Value {
    sql(
        root,
        r#"import sqlite3,sys,json
c=sqlite3.connect('file:'+sys.argv[1]+'?mode=ro',uri=True)
print(json.dumps({
 'templates':c.execute('SELECT name,body,position,revision FROM templates ORDER BY position').fetchall(),
 'manifest':c.execute('SELECT entity,entity_id,source_sha256 FROM import_manifest ORDER BY entity_id').fetchall(),
 'config':c.execute('SELECT key,value,position,revision FROM project_config ORDER BY key').fetchall(),
 'counters':c.execute('SELECT * FROM counters ORDER BY project_id,name').fetchall(),
 'progress':c.execute("SELECT key,value,revision FROM daemon_config WHERE key LIKE 'import:%' OR key LIKE 'import-state:%' ORDER BY key").fetchall()}))
c.close()"#,
    )
}
#[test]
fn native_command_resume_checks_all_retained_hashes_before_admitting_new_rows() {
    let root = fixture();
    let templates = root.path().join("source/.orchestry/templates");
    std::fs::rename(templates.join(".md"), templates.join("z.md")).unwrap();
    unfinished(root.path(), &[]);
    let dispatch_completion = || {
        sql(
            root.path(),
            r#"import sqlite3,sys,json
with sqlite3.connect('file:'+sys.argv[1]+'?mode=ro',uri=True) as c:
    print(json.dumps(c.execute("""
        SELECT value, revision,
               (SELECT count(*) FROM daemon_config WHERE key GLOB 'import-complete:v1:*')
        FROM daemon_config WHERE key='dispatch'
    """).fetchone()))"#,
        )
    };
    sql(
        root.path(),
        r#"import sqlite3,sys
with sqlite3.connect(sys.argv[1]) as c:
    c.execute("INSERT INTO daemon_config VALUES('dispatch','on',7)")
    c.execute("""CREATE TRIGGER refuse_off BEFORE UPDATE ON daemon_config
                 WHEN NEW.key='dispatch' AND NEW.value='off'
                 BEGIN SELECT RAISE(ABORT,'synthetic reset refusal'); END""")
print("null")"#,
    );
    let first = logical(root.path());
    let output = run(root.path(), &["--resume"]);
    assert_eq!(output.status.code(), Some(1), "{output:?}");
    let value: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(
        value["detail"],
        "completion transaction did not confirm success; retry with --resume"
    );
    assert_eq!(dispatch_completion(), serde_json::json!(["on", 7, 0]));
    assert_eq!(logical(root.path()), first);
    assert!(!root.path().join("source/.orch-project").exists());
    sql(
        root.path(),
        r#"import sqlite3,sys
with sqlite3.connect(sys.argv[1]) as c:
    c.execute("DROP TRIGGER refuse_off")
print("null")"#,
    );
    assert_eq!(
        first["templates"],
        serde_json::json!([["z", "synthetic body", 1, 1]])
    );
    let manifest = first["manifest"].as_array().unwrap();
    assert_eq!(manifest.len(), FIXTURE_ROWS + STATE_MANIFEST_ROWS);
    assert_fixture_manifest(&first["manifest"], &[("z", "synthetic body")]);
    assert_eq!(
        manifest.iter().filter(|row| row[0] == "config").count(),
        DEFAULT_CONFIG_ROWS
    );
    let template = manifest.iter().find(|row| row[0] == "template").unwrap();
    assert_eq!(template[1], "z");
    assert_eq!(template[2].as_str().unwrap().len(), 64);
    let progress: serde_json::Value = serde_json::from_str(
        first["progress"]
            .as_array()
            .unwrap()
            .iter()
            .find(|row| row[0].as_str().unwrap().starts_with("import:"))
            .unwrap()[1]
            .as_str()
            .unwrap(),
    )
    .unwrap();
    assert_eq!(progress["status"], "unfinished");
    assert_eq!(
        progress["source"],
        root.path().join("source").to_str().unwrap()
    );
    unfinished(root.path(), &[]);
    let resumed = logical(root.path());
    assert_eq!(resumed["templates"], first["templates"]);
    assert_eq!(resumed["manifest"], first["manifest"]);
    assert_eq!(
        resumed, first,
        "unchanged replay must preserve every observed row"
    );
    // A new earlier name must not commit before a changed/missing retained one.
    std::fs::write(templates.join("a.md"), "new row").unwrap();
    std::fs::write(templates.join("z.md"), "changed body").unwrap();
    assert_eq!(run(root.path(), &["--resume"]).status.code(), Some(1));
    assert_eq!(logical(root.path()), resumed);
    std::fs::remove_file(templates.join("z.md")).unwrap();
    assert_eq!(run(root.path(), &["--resume"]).status.code(), Some(1));
    assert_eq!(logical(root.path()), resumed);
    std::fs::write(templates.join("z.md"), "synthetic body").unwrap();
    assert_eq!(run(root.path(), &["--resume"]).status.code(), Some(0));
    let restored = logical(root.path());
    assert_eq!(dispatch_completion(), serde_json::json!(["off", 8, 1]));
    assert_eq!(restored["templates"].as_array().unwrap().len(), 2);
    assert_eq!(
        restored["manifest"].as_array().unwrap().len(),
        FIXTURE_ROWS + STATE_MANIFEST_ROWS + 1
    );
    assert_fixture_manifest(
        &restored["manifest"],
        &[("z", "synthetic body"), ("a", "new row")],
    );
    assert_eq!(restored["templates"][0], first["templates"][0]);
    assert!(root.path().join("source/.orch-project").exists());
}

#[test]
fn retained_state_provenance_drift_refuses_before_an_appended_template() {
    for damage in ["hash", "missing", "onboarding", "source"] {
        let root = fixture();
        unfinished(root.path(), &[]);
        assert_fixture_manifest(&logical(root.path())["manifest"], &[("", "synthetic body")]);
        match damage {
            "hash" => {
                sql(
                    root.path(),
                    r#"import sqlite3,sys
c=sqlite3.connect(sys.argv[1]);c.execute("UPDATE import_manifest SET source_sha256=? WHERE entity='state'",('0'*64,));c.commit();c.close();print('null')"#,
                );
            }
            "missing" => {
                sql(
                    root.path(),
                    r#"import sqlite3,sys
c=sqlite3.connect(sys.argv[1]);c.execute("DELETE FROM import_manifest WHERE entity='state'");c.commit();c.close();print('null')"#,
                );
            }
            "onboarding" => {
                sql(
                    root.path(),
                    r#"import sqlite3,sys
c=sqlite3.connect(sys.argv[1]);c.execute("UPDATE project_config SET value='true' WHERE key='onboarding_completed'");c.commit();c.close();print('null')"#,
                );
            }
            "source" => {
                std::fs::write(root.path().join("source/.orchestry/state.json"), "{}").unwrap()
            }
            _ => unreachable!(),
        }
        std::fs::write(
            root.path().join("source/.orchestry/templates/a.md"),
            "new row",
        )
        .unwrap();
        let before = logical(root.path());
        let output = run(root.path(), &["--resume"]);
        assert_eq!(
            output.status.code(),
            Some(if damage == "source" { 2 } else { 1 }),
            "{damage}: {output:?}"
        );
        let report: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
        assert_eq!(report["imported"], 0, "{damage}: {report}");
        assert_eq!(report["unfinished"], damage != "source");
        assert_eq!(logical(root.path()), before, "{damage}");
        assert_eq!(
            std::fs::read(root.path().join("source/.orchestry/templates/a.md")).unwrap(),
            b"new row"
        );
        assert!(!root.path().join("source/.orch-project").exists());
    }
}

#[test]
fn native_command_conflict_rolls_back_entity_manifest_and_progress_together() {
    let root = fixture();
    unfinished(root.path(), &[]);
    sql(
        root.path(),
        r#"import sqlite3,sys,json
c=sqlite3.connect(sys.argv[1]);c.execute("INSERT INTO templates(project_id,name,body,position,revision) SELECT project_id,'a','external row',1,1 FROM templates LIMIT 1");c.commit();c.close();print('null')"#,
    );
    std::fs::write(
        root.path().join("source/.orchestry/templates/a.md"),
        "source row",
    )
    .unwrap();
    let before = logical(root.path());
    let output = run(root.path(), &["--resume"]);
    assert_eq!(output.status.code(), Some(1), "{output:?}");
    let after = logical(root.path());
    // Retained rows replay without writes. The conflicting batch must leave
    // every entity, manifest and progress field, including revision, unchanged.
    assert_eq!(after["templates"], before["templates"]);
    assert_eq!(after["manifest"], before["manifest"]);
    assert_eq!(after["progress"], before["progress"]);
}

#[test]
#[cfg(target_os = "linux")]
fn interrupted_project_record_is_not_reinterpreted_as_an_absent_destination() {
    let root = fixture();
    unfinished(root.path(), &[]);
    let home = root.path().join("data");
    let record = home.join("projects");
    std::fs::create_dir_all(&record).unwrap();
    use std::os::unix::fs::PermissionsExt;
    std::fs::set_permissions(&record, std::fs::Permissions::from_mode(0o700)).unwrap();
    use sha2::{Digest, Sha256};
    let project = orch_infra::data_dir::paths::default_name(&root.path().join("source")).unwrap();
    let hash = format!("{:x}", Sha256::digest(project.as_bytes()));
    let record_file = record.join(hash);
    std::fs::write(&record_file, "interrupted").unwrap();
    std::fs::set_permissions(&record_file, std::fs::Permissions::from_mode(0o600)).unwrap();
    let before = snapshot(&home);
    for args in [&["--resume", "--dry-run"][..], &["--resume"][..]] {
        let output = run(root.path(), args);
        assert_eq!(output.status.code(), Some(2), "{output:?}");
        let after = snapshot(&home);
        assert_eq!(
            after.keys().collect::<Vec<_>>(),
            before.keys().collect::<Vec<_>>()
        );
        for (path, (bytes, metadata)) in &before {
            let (actual_bytes, actual_metadata) = &after[path];
            assert!(actual_bytes == bytes, "bytes changed at {path:?}");
            assert_eq!(actual_metadata, metadata, "metadata changed at {path:?}");
        }
    }
}

#[test]
fn termination_drains_a_blocked_native_operation_before_releasing_both_guards() {
    use nix::fcntl::{Flock, FlockArg};
    use nix::sys::signal::{Signal, kill};
    use nix::unistd::Pid;
    use std::io::{BufRead, BufReader, Write};
    use std::process::Stdio;
    use std::time::{Duration, Instant};
    struct Process(std::process::Child);
    impl Drop for Process {
        fn drop(&mut self) {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }
    let root = fixture();
    let legacy = root.path().join("source/.orchestry/.daemon-owner.lock");
    std::fs::write(&legacy, "synthetic holder").unwrap();
    unfinished(root.path(), &[]);
    let db = database(root.path());
    let lock = db.parent().unwrap().join("orch.lock");
    let mut blocker = Process(
        python(root.path())
            .args([
                "-u",
                "-c",
                r#"import sqlite3,sys
c=sqlite3.connect(sys.argv[1]);c.execute('BEGIN IMMEDIATE');print('locked',flush=True)
sys.stdin.readline();c.rollback();c.close()"#,
            ])
            .arg(&db)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .expect("Linux importer tests require Python 3 with sqlite3"),
    );
    let mut ready = String::new();
    BufReader::new(blocker.0.stdout.take().unwrap())
        .read_line(&mut ready)
        .unwrap();
    assert_eq!(ready.trim(), "locked");
    let mut child = Process(
        command_at_home(root.path(), &["--resume"], &root.path().join("data"), None)
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap(),
    );
    let held = |path: &Path| {
        Flock::lock(
            std::fs::File::open(path).unwrap(),
            FlockArg::LockExclusiveNonblock,
        )
        .is_err()
    };
    let deadline = Instant::now() + Duration::from_secs(5);
    let child_pid = child.0.id();
    let published = || {
        std::fs::read(&lock)
            .ok()
            .and_then(|b| serde_json::from_slice::<serde_json::Value>(&b).ok())
            .is_some_and(|v| v["pid"].as_u64() == Some(child_pid as u64))
    };
    while !published() {
        assert!(
            Instant::now() < deadline,
            "caller never acquired destination guard"
        );
        if let Some(status) = child.0.try_wait().unwrap() {
            use std::io::Read;
            let mut text = String::new();
            child
                .0
                .stdout
                .take()
                .unwrap()
                .read_to_string(&mut text)
                .unwrap();
            panic!("caller exited before native operation: {status}: {text}");
        }
        std::thread::yield_now();
    }
    assert!(held(&legacy));
    kill(Pid::from_raw(child.0.id() as i32), Signal::SIGTERM).unwrap();
    assert!(held(&lock));
    assert!(held(&legacy));
    assert!(child.0.try_wait().unwrap().is_none());
    // Releasing the real SQLite write lock permits native startup/admission to
    // finish; the CLI must await that operation and native close after SIGTERM.
    blocker
        .0
        .stdin
        .take()
        .unwrap()
        .write_all(b"release\n")
        .unwrap();
    assert!(blocker.0.wait().unwrap().success());
    let deadline = Instant::now() + Duration::from_secs(10);
    let status = loop {
        if let Some(status) = child.0.try_wait().unwrap() {
            break status;
        }
        assert!(Instant::now() < deadline, "cancelled caller did not drain");
        std::thread::yield_now();
    };
    assert_eq!(status.code(), Some(1));
    assert!(!held(&lock));
    assert!(!held(&legacy));
    assert!(!root.path().join("source/.orch-project").exists());
    let rows = logical(root.path());
    assert_eq!(rows["templates"].as_array().unwrap().len(), 1);
    assert_eq!(
        rows["manifest"].as_array().unwrap().len(),
        FIXTURE_ROWS + STATE_MANIFEST_ROWS
    );
    assert_fixture_manifest(&rows["manifest"], &[("", "synthetic body")]);
    assert_eq!(run(root.path(), &["--resume"]).status.code(), Some(0));
    let completed = logical(root.path());
    for table in ["templates", "manifest"] {
        assert_eq!(completed[table], rows[table], "{table}");
    }
    let mut expected_counters = rows["counters"].clone();
    for counter in expected_counters.as_array_mut().unwrap() {
        if counter[1] == "position:config" {
            counter[2] = serde_json::json!(20);
        }
    }
    assert_eq!(completed["counters"], expected_counters);
    let mut expected_config = rows["config"].as_array().unwrap().clone();
    expected_config.push(serde_json::json!(["preapproval", "false", 20, 1]));
    expected_config.sort_by(|left, right| left[0].as_str().cmp(&right[0].as_str()));
    assert_eq!(completed["config"], serde_json::json!(expected_config));
    assert_eq!(run(root.path(), &["--resume"]).status.code(), Some(0));
    assert_eq!(
        logical(root.path()),
        completed,
        "completed replay preserves the policy revision"
    );
    assert!(
        completed["progress"]
            .as_array()
            .unwrap()
            .iter()
            .all(|row| !row[0].as_str().unwrap().starts_with("import:"))
    );
    assert!(root.path().join("source/.orch-project").exists());
}

#[test]
#[cfg(target_os = "linux")]
fn explicit_destination_refuses_a_required_record_home_inside_the_source() {
    let root = fixture();
    let source = root.path().join("source");
    let home = source.join(".orchestry/unsafe-data-home");
    let destination = root.path().join("explicit-destination");
    let before = snapshot(&source);
    for args in [&["--dry-run"][..], &[][..], &["--resume"][..]] {
        let output = command_at_home(root.path(), args, &home, None)
            .env("ORCH_DATA_DIR", &destination)
            .output()
            .unwrap();
        assert_eq!(output.status.code(), Some(2), "{output:?}");
        let value: Value = serde_json::from_slice(&output.stdout).unwrap();
        assert_eq!(value["exit_code"], 2);
        assert_eq!(value["imported"], 0);
        assert!(!home.exists());
        assert!(!destination.exists());
        assert_eq!(snapshot(&source), before);
    }
}

#[test]
#[cfg(target_os = "linux")]
fn refused_destination_symlink_preserves_its_non_access_time_metadata() {
    use std::os::unix::fs::MetadataExt;
    let root = fixture();
    unfinished(root.path(), &[]);
    let destination = database(root.path()).parent().unwrap().to_owned();
    let alias = root.path().join("destination-link");
    std::os::unix::fs::symlink(&destination, &alias).unwrap();
    let output = python(root.path())
        .args([
            "-c",
            "import os,sys; os.utime(sys.argv[1],ns=(1,1),follow_symlinks=False)",
        ])
        .arg(&alias)
        .output()
        .unwrap();
    assert!(output.status.success(), "{output:?}");
    let observe = || {
        let m = std::fs::symlink_metadata(&alias).unwrap();
        (
            m.dev(),
            m.ino(),
            m.mode(),
            m.mtime(),
            m.mtime_nsec(),
            m.ctime(),
            m.ctime_nsec(),
        )
    };
    let before = observe();
    let output = command_at_home(
        root.path(),
        &["--resume", "--dry-run"],
        &root.path().join("data"),
        None,
    )
    .env("ORCH_DATA_DIR", &alias)
    .output()
    .unwrap();
    assert_eq!(output.status.code(), Some(2), "{output:?}");
    assert_eq!(observe(), before);
}

#[test]
fn existing_destination_with_an_aliased_parent_resumes_on_the_native_writer() {
    let root = fixture();
    std::fs::create_dir_all(root.path().join("real/home")).unwrap();
    std::os::unix::fs::symlink(root.path().join("real"), root.path().join("alias")).unwrap();
    let destination = root.path().join("alias/home/destination");
    let mut first = None;
    for args in [&[][..], &["--resume"][..]] {
        let output = command_at_home(root.path(), args, &root.path().join("data-home"), None)
            .env("ORCH_DATA_DIR", &destination)
            .output()
            .unwrap();
        assert_eq!(output.status.code(), Some(0), "{output:?}");
        let value: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
        assert_eq!(
            value["imported"],
            if args.is_empty() { FIXTURE_ROWS } else { 0 },
            "{value}"
        );
        assert_eq!(value["exit_code"], 0);
        assert_eq!(value["unfinished"], false);
        let output = python(root.path()).args(["-c", r#"import sqlite3,sys,json
c=sqlite3.connect('file:'+sys.argv[1]+'?mode=ro',uri=True)
print(json.dumps({t:c.execute('SELECT * FROM '+t+' ORDER BY 1,2').fetchall() for t in ['templates','import_manifest','daemon_config','project_config','counters']}))"#])
            .arg(destination.join("orch.db")).output().unwrap();
        assert!(output.status.success(), "{output:?}");
        let rows: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
        if let Some(first) = &first {
            assert_eq!(&rows, first);
        } else {
            first = Some(rows);
        }
    }
    let output = python(root.path()).args(["-c", "import sqlite3,sys,json; c=sqlite3.connect('file:'+sys.argv[1]+'?mode=ro',uri=True); print(json.dumps([c.execute('SELECT count(*),min(revision),max(revision) FROM templates').fetchone(),c.execute('SELECT entity,entity_id,source_sha256 FROM import_manifest ORDER BY entity,entity_id').fetchall()])); c.close()"])
        .arg(root.path().join("real/home/destination/orch.db")).output().unwrap();
    assert!(output.status.success(), "{output:?}");
    let rows: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(rows[0], serde_json::json!([1, 1, 1]));
    assert_eq!(
        rows[1].as_array().unwrap().len(),
        FIXTURE_ROWS + STATE_MANIFEST_ROWS
    );
    assert_fixture_manifest(&rows[1], &[("", "synthetic body")]);
    assert!(root.path().join("source/.orch-project").exists());
    assert_eq!(
        std::fs::read(root.path().join("source/.orchestry/templates/.md")).unwrap(),
        b"synthetic body"
    );
}

#[test]
fn missing_explicit_parent_is_a_prewrite_refusal_without_initializing_home() {
    let root = fixture();
    let destination = root.path().join("missing-parent/destination");
    let output = command_at_home(root.path(), &[], &root.path().join("unused-home"), None)
        .env("ORCH_DATA_DIR", &destination)
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(2), "{output:?}");
    let value: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(value["unfinished"], false);
    assert_eq!(value["imported"], 0);
    assert!(!destination.exists());
    assert!(!root.path().join("unused-home").exists());
}

// This delays a real File::read in the genuine CLI, rather than replacing the
// preflight, worker or lock. It models an uninterruptible read's lifetime; it
// cannot reproduce a kernel D-state or establish an upper bound on that wait.
#[test]
#[cfg(target_os = "linux")]
fn signals_drain_blocked_source_reads_before_unlocking_and_never_admit_a_write() {
    use nix::fcntl::{Flock, FlockArg};
    use nix::sys::signal::{Signal, kill};
    use nix::unistd::Pid;
    use std::process::Stdio;
    use std::time::{Duration, Instant};
    struct Process(std::process::Child);
    impl Drop for Process {
        fn drop(&mut self) {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }
    let helper = tempfile::tempdir().unwrap();
    let library = helper.path().join("read-gate.so");
    let compiled = Command::new("cc")
        .args(["-shared", "-fPIC", "-Wall", "-Wextra", "-Werror"])
        .arg(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/import_read_gate.c"
        ))
        .args(["-ldl", "-o"])
        .arg(&library)
        .output()
        .expect("Linux blocked-read regression requires cc");
    assert!(compiled.status.success(), "{compiled:?}");
    // The second read is the pre-first-write load, after preflight accepted the
    // same bytes. Both signal handlers must retain and drain either worker.
    for (args, read) in [(&["--dry-run"][..], 1), (&[][..], 1), (&[][..], 2)] {
        for signal in [Some(Signal::SIGINT), Some(Signal::SIGTERM), None] {
            if signal.is_none() && read != 2 {
                continue;
            }
            let root = fixture();
            let legacy = root.path().join("source/.orchestry/.daemon-owner.lock");
            std::fs::write(&legacy, "synthetic holder").unwrap();
            let ready = root.path().join("ready");
            let release = root.path().join("release");
            let mut child = Process(
                command_at_home(root.path(), args, &root.path().join("data"), None)
                    .env("LD_PRELOAD", &library)
                    .env(
                        "IMPORT_GATE_FILE",
                        root.path().join("source/.orchestry/templates/.md"),
                    )
                    .env("IMPORT_GATE_READ", read.to_string())
                    .env("IMPORT_GATE_READY", &ready)
                    .env("IMPORT_GATE_RELEASE", &release)
                    .stdout(Stdio::piped())
                    .stderr(Stdio::piped())
                    .spawn()
                    .unwrap(),
            );
            let deadline = Instant::now() + Duration::from_secs(10);
            while !ready.exists() {
                assert!(
                    child.0.try_wait().unwrap().is_none(),
                    "caller exited before read {read}"
                );
                assert!(
                    Instant::now() < deadline,
                    "caller never reached read {read}"
                );
                std::thread::sleep(Duration::from_millis(1));
            }
            let held = || {
                Flock::lock(
                    std::fs::File::open(&legacy).unwrap(),
                    FlockArg::LockExclusiveNonblock,
                )
                .is_err()
            };
            assert!(held());
            if let Some(signal) = signal {
                kill(Pid::from_raw(child.0.id() as i32), signal).unwrap();
            } else {
                // The open descriptor sees changed bytes after a successful check.
                std::fs::write(root.path().join("source/.orchestry/templates/.md"), [0xff])
                    .unwrap();
            }
            // Observe a continued hold, not just the instant before delivery.
            for _ in 0..20 {
                std::thread::sleep(Duration::from_millis(5));
                assert!(child.0.try_wait().unwrap().is_none());
                assert!(held(), "source unlocked with an outstanding read");
                assert!(!root.path().join("data").exists());
            }
            std::fs::write(&release, []).unwrap();
            let deadline = Instant::now() + Duration::from_secs(10);
            let status = loop {
                if let Some(status) = child.0.try_wait().unwrap() {
                    break status;
                }
                assert!(Instant::now() < deadline, "caller failed to drain");
                std::thread::sleep(Duration::from_millis(1));
            };
            assert_eq!(status.code(), Some(2));
            assert!(!held());
            assert!(!root.path().join("data").exists());
            assert!(!root.path().join("source/.orch-project").exists());
            use std::io::Read;
            let mut bytes = Vec::new();
            child
                .0
                .stdout
                .take()
                .unwrap()
                .read_to_end(&mut bytes)
                .unwrap();
            let value: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
            assert_eq!(value["imported"], 0);
            assert_eq!(value["unfinished"], false);
        }
    }
}

// Issue 538: the second read of a template is the only place a same-size
// replacement is caught. Replace the gated template, after preflight accepted
// it, with different bytes that are still valid UTF-8 and just as long, so
// neither decoding nor the admitted-size check can refuse it: only the
// comparison with the preflight hash does.
#[test]
fn template_replaced_with_different_valid_utf8_after_preflight_is_refused_before_any_write() {
    use std::process::Stdio;
    use std::time::{Duration, Instant};
    struct Process(std::process::Child);
    impl Drop for Process {
        fn drop(&mut self) {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }
    const ORIGINAL: &str = "synthetic body";
    const REPLACEMENT: &str = "SYNTHETIC BODY";
    assert_eq!(ORIGINAL.len(), REPLACEMENT.len());
    let helper = tempfile::tempdir().unwrap();
    let library = helper.path().join("read-gate.so");
    let compiled = Command::new("cc")
        .args(["-shared", "-fPIC", "-Wall", "-Wextra", "-Werror"])
        .arg(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/import_read_gate.c"
        ))
        .args(["-ldl", "-o"])
        .arg(&library)
        .output()
        .expect("Linux blocked-read regression requires cc");
    assert!(compiled.status.success(), "{compiled:?}");
    // Read 2 is the verified load before the first destination write, in both
    // modes. The unchanged template must make it refuse; the first read is the
    // preflight's own, which the replacement must not precede.
    for args in [&["--dry-run"][..], &[][..]] {
        let root = fixture();
        let template = root.path().join("source/.orchestry/templates/.md");
        assert_eq!(fs::read_to_string(&template).unwrap(), ORIGINAL);
        let ready = root.path().join("ready");
        let release = root.path().join("release");
        let mut child = Process(
            command_at_home(root.path(), args, &root.path().join("data"), None)
                .env("LD_PRELOAD", &library)
                .env("IMPORT_GATE_FILE", &template)
                .env("IMPORT_GATE_READ", "2")
                .env("IMPORT_GATE_READY", &ready)
                .env("IMPORT_GATE_RELEASE", &release)
                .stdout(Stdio::piped())
                .stderr(Stdio::piped())
                .spawn()
                .unwrap(),
        );
        let deadline = Instant::now() + Duration::from_secs(10);
        while !ready.exists() {
            assert!(
                child.0.try_wait().unwrap().is_none(),
                "caller exited before the verified load"
            );
            assert!(
                Instant::now() < deadline,
                "caller never reached the verified load"
            );
            std::thread::sleep(Duration::from_millis(1));
        }
        // Preflight already accepted ORIGINAL. The held descriptor is the same
        // inode, so the read that follows sees these bytes.
        fs::write(&template, REPLACEMENT).unwrap();
        fs::write(&release, []).unwrap();
        let deadline = Instant::now() + Duration::from_secs(10);
        let status = loop {
            if let Some(status) = child.0.try_wait().unwrap() {
                break status;
            }
            assert!(Instant::now() < deadline, "caller failed to finish");
            std::thread::sleep(Duration::from_millis(1));
        };
        use std::io::Read;
        let mut bytes = Vec::new();
        child
            .0
            .stdout
            .take()
            .unwrap()
            .read_to_end(&mut bytes)
            .unwrap();
        let value: Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(status.code(), Some(2), "{args:?}: {value}");
        assert_eq!(value["imported"], 0, "{args:?}");
        assert_eq!(value["unfinished"], false, "{args:?}");
        assert_eq!(
            value["detail"], "source changed or load was cancelled before writing",
            "{args:?}"
        );
        assert!(!root.path().join("data").exists(), "{args:?}");
        assert!(!root.path().join("source/.orch-project").exists());
        assert_eq!(fs::read_to_string(&template).unwrap(), REPLACEMENT);
    }
}

// Build the file-handling fault interposer (import_fault_gate.c) next to the test.
// Like the read gate it is preloaded into one synthetic `orch import` child, so no
// importer branch or production hook exists for it. It works for any uid, so these
// scenarios also run when the suite is executed by a privileged user.
#[cfg(target_os = "linux")]
fn compile_fault_gate(dir: &Path) -> std::path::PathBuf {
    let library = dir.join("fault-gate.so");
    let compiled = Command::new("cc")
        .args(["-shared", "-fPIC", "-Wall", "-Wextra", "-Werror"])
        .arg(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/import_fault_gate.c"
        ))
        .args(["-ldl", "-o"])
        .arg(&library)
        .output()
        .expect("Linux file-fault regression requires cc");
    assert!(compiled.status.success(), "{compiled:?}");
    library
}

fn default_destination(root: &Path) -> std::path::PathBuf {
    root.join("data")
        .join(orch_infra::data_dir::paths::default_name(&root.join("source")).unwrap())
}

// Issue 528. Once the holder bytes are on disk or the first directory exists, an
// error cannot certify that nothing changed: the importer must say exit 1 and
// unfinished, not exit 2 and unfinished=false. The fault is a failing fsync of
// orch.lock, so it fires after the holder record was written, whoever runs it.
#[cfg(target_os = "linux")]
fn run_with_failing_lock_sync(root: &Path, args: &[&str], hits: &Path) -> (Output, Value) {
    let library = compile_fault_gate(hits.parent().unwrap());
    let output = command_at_home(root, args, &root.join("data"), None)
        .env("LD_PRELOAD", &library)
        .env("IMPORT_FAULT_FSYNC_SUFFIX", "/orch.lock")
        .env("IMPORT_FAULT_HIT", hits)
        .output()
        .unwrap();
    let value: Value = serde_json::from_slice(&output.stdout)
        .unwrap_or_else(|error| panic!("{error}: {output:?}"));
    assert!(
        fs::read(hits).is_ok_and(|bytes| !bytes.is_empty() && bytes.iter().all(|b| *b == b's')),
        "the injected holder sync failure never fired: {value}"
    );
    (output, value)
}

#[cfg(target_os = "linux")]
fn assert_holder_record_was_published(lock: &Path) {
    let holder: Value = serde_json::from_slice(&fs::read(lock).unwrap())
        .expect("the holder record was written before the sync failed");
    assert_eq!(holder["executable"], "orch import");
}

#[test]
#[cfg(target_os = "linux")]
fn holder_sync_failure_after_publication_leaves_a_retained_import_unfinished_and_resumable() {
    let root = fixture();
    unfinished(root.path(), &[]);
    let lock = default_destination(root.path()).join("orch.lock");
    let before = fs::read(&lock).unwrap();
    let helper = tempfile::tempdir().unwrap();
    let (output, value) =
        run_with_failing_lock_sync(root.path(), &["--resume"], &helper.path().join("hits"));
    assert_eq!(output.status.code(), Some(1), "{value}");
    assert_eq!(value["exit_code"], 1);
    assert_eq!(value["unfinished"], true, "{value}");
    assert_eq!(value["imported"], 0);
    // The failing closure really ran after the first publication write.
    assert_ne!(fs::read(&lock).unwrap(), before);
    assert_holder_record_was_published(&lock);
    // The recovery signal is true: the retained import still resumes to completion.
    let resumed = run(root.path(), &["--resume"]);
    assert_eq!(resumed.status.code(), Some(0), "{resumed:?}");
}

#[test]
#[cfg(target_os = "linux")]
fn holder_sync_failure_after_the_first_mkdir_leaves_a_fresh_import_unfinished() {
    use std::os::unix::fs::PermissionsExt;
    // Without a data home the failing mkdir chain starts above the destination;
    // with one, the destination directory is the first and only directory made.
    for home_exists in [false, true] {
        let root = fixture();
        if home_exists {
            fs::create_dir(root.path().join("data")).unwrap();
            fs::set_permissions(root.path().join("data"), fs::Permissions::from_mode(0o700))
                .unwrap();
        }
        let helper = tempfile::tempdir().unwrap();
        let (output, value) =
            run_with_failing_lock_sync(root.path(), &[], &helper.path().join("hits"));
        assert_eq!(
            output.status.code(),
            Some(1),
            "home_exists={home_exists}: {value}"
        );
        assert_eq!(
            value["unfinished"], true,
            "home_exists={home_exists}: {value}"
        );
        assert_eq!(value["imported"], 0);
        let destination = default_destination(root.path());
        assert!(destination.is_dir(), "the first mkdir did succeed");
        assert_holder_record_was_published(&destination.join("orch.lock"));
        assert!(!destination.join("orch.db").exists());
    }
}

// Issue 531: the project record names where a project's import lives, and the
// importer reads it through a descriptor that must not advance its access time
// (ADR 0025). A retained destination at a non-default path, reachable only through
// the record, tells "resolved the recorded destination" from "fell back to the
// default one": the first refuses without --resume, the second would import afresh.
#[cfg(target_os = "linux")]
struct RecordedDestination {
    root: tempfile::TempDir,
    record: std::path::PathBuf,
    destination: std::path::PathBuf,
}

#[cfg(target_os = "linux")]
fn recorded_destination() -> RecordedDestination {
    use std::os::unix::fs::PermissionsExt;
    use std::time::{Duration, SystemTime};
    let root = fixture();
    let destination = root.path().canonicalize().unwrap().join("custom/dest");
    unfinished_at(root.path(), &destination, || {
        let output = command_at_home(root.path(), &["--resume"], &root.path().join("data"), None)
            .env("ORCH_DATA_DIR", &destination)
            .output()
            .unwrap();
        assert_eq!(output.status.code(), Some(1), "{output:?}");
        serde_json::from_slice(&output.stdout).unwrap()
    });
    let home = root.path().join("data");
    let records = home.join("projects");
    fs::create_dir_all(&records).unwrap();
    for dir in [&home, &records] {
        fs::set_permissions(dir, fs::Permissions::from_mode(0o700)).unwrap();
    }
    let project = orch_infra::data_dir::paths::default_name(&root.path().join("source")).unwrap();
    let record = records.join(format!("{:x}", Sha256::digest(project.as_bytes())));
    fs::write(&record, format!("{}\n", destination.display())).unwrap();
    fs::set_permissions(&record, fs::Permissions::from_mode(0o600)).unwrap();
    // A stale access time older than the write times: an ordinary read advances it
    // on strictatime and on relatime mounts, so only a preserving read keeps it.
    fs::File::open(&record)
        .unwrap()
        .set_times(
            fs::FileTimes::new()
                .set_accessed(SystemTime::UNIX_EPOCH + Duration::new(946684800, 123456789)),
        )
        .unwrap();
    RecordedDestination {
        root,
        record,
        destination,
    }
}

// Every stat field, access time included; lstat never reads or touches the file.
#[cfg(target_os = "linux")]
fn record_stat(path: &Path) -> Vec<i128> {
    use std::os::unix::fs::MetadataExt;
    let m = fs::symlink_metadata(path).unwrap();
    [
        m.dev() as i128,
        m.ino() as i128,
        m.mode() as i128,
        m.nlink() as i128,
        m.uid() as i128,
        m.gid() as i128,
        m.size() as i128,
        m.atime() as i128,
        m.atime_nsec() as i128,
        m.mtime() as i128,
        m.mtime_nsec() as i128,
        m.ctime() as i128,
        m.ctime_nsec() as i128,
    ]
    .to_vec()
}

#[cfg(target_os = "linux")]
fn import_with_record_faults(
    fixture: &RecordedDestination,
    args: &[&str],
    envs: &[(&str, &str)],
) -> (Output, Value, Vec<u8>) {
    let root = fixture.root.path();
    let helper = tempfile::tempdir().unwrap();
    let library = compile_fault_gate(helper.path());
    let hits = helper.path().join("hits");
    let mut command = command_at_home(root, args, &root.join("data"), None);
    command
        .env("LD_PRELOAD", &library)
        .env("IMPORT_FAULT_HIT", &hits)
        .env(
            "IMPORT_FAULT_READ_SUFFIX",
            format!(
                "/projects/{}",
                fixture.record.file_name().unwrap().to_str().unwrap()
            ),
        )
        .envs(envs.iter().copied());
    let output = command.output().unwrap();
    let value: Value = serde_json::from_slice(&output.stdout)
        .unwrap_or_else(|error| panic!("{error}: {output:?}"));
    (output, value, fs::read(&hits).unwrap_or_default())
}

#[test]
#[cfg(target_os = "linux")]
fn valid_private_project_record_resolves_its_destination_and_keeps_every_record_stat_field() {
    let fixture = recorded_destination();
    let before = record_stat(&fixture.record);
    let (output, value, hits) = import_with_record_faults(&fixture, &[], &[]);
    // The retained destination was found through the record, so a write without
    // --resume refuses it; an unresolved record would have imported afresh.
    assert_eq!(output.status.code(), Some(2), "{value}");
    assert_eq!(
        value["detail"],
        "existing destination requires --resume; no import batches admitted"
    );
    assert_eq!(value["imported"], 0);
    assert!(!default_destination(fixture.root.path()).exists());
    // The record really was read, and the read left it exactly as it was.
    assert!(hits.contains(&b'r'), "the importer never read the record");
    assert_eq!(record_stat(&fixture.record), before);
    assert_eq!(
        fs::read_to_string(&fixture.record).unwrap(),
        format!("{}\n", fixture.destination.display())
    );
}

#[test]
#[cfg(target_os = "linux")]
fn project_record_is_refused_before_any_read_when_access_time_preservation_cannot_be_enabled() {
    // The fault fails the descriptor flag that stops reads from advancing atime.
    // No fallback to an ordinary read is permitted: the record must stay unread.
    for args in [&[][..], &["--dry-run"][..], &["--resume"][..]] {
        let fixture = recorded_destination();
        let before = record_stat(&fixture.record);
        let (output, value, hits) =
            import_with_record_faults(&fixture, args, &[("IMPORT_FAULT_NOATIME", "1")]);
        assert!(
            hits.contains(&b'n'),
            "{args:?}: the injected flag failure never fired"
        );
        assert_eq!(output.status.code(), Some(2), "{args:?}: {value}");
        assert_eq!(
            value["detail"], "project record is invalid; refusing to retarget it",
            "{args:?}"
        );
        assert_eq!(value["imported"], 0);
        assert_eq!(value["unfinished"], false);
        assert!(
            !hits.contains(&b'r'),
            "{args:?}: the record was read although preservation failed"
        );
        assert_eq!(record_stat(&fixture.record), before, "{args:?}");
        assert!(!default_destination(fixture.root.path()).exists());
    }
}

#[test]
fn templates_are_imported_byte_for_byte() {
    let root = fixture();
    let mut expected = vec![
        ("".to_owned(), "synthetic body".to_owned()),
        ("default".into(), "custom default, never seeded".into()),
        ("review-checklist_v2.1".into(), "hello".into()),
        ("notes.md".into(), "".into()),
        (".".into(), "\u{feff}hi\r\n".into()),
        ("..".into(), "a\0b".into()),
        (" sp ace ".into(), "x".into()),
        ("A".into(), "x".into()),
        ("a".into(), "x".into()),
        ("é".into(), "x".into()),
        ("e\u{301}".into(), "x".into()),
        ("\n\u{1b}\u{202e}\\".into(), "x".into()),
        ("x".repeat(252), "x".repeat(65_536)),
    ];
    for (name, body) in &expected {
        std::fs::write(
            root.path()
                .join("source/.orchestry/templates")
                .join(format!("{name}.md")),
            body,
        )
        .unwrap();
    }
    for name in ["x.MD", "notes.txt", "x.markdown", "x.md~", "md"] {
        std::fs::write(
            root.path().join("source/.orchestry/templates").join(name),
            [0xff],
        )
        .unwrap();
    }
    let dry: serde_json::Value =
        serde_json::from_slice(&run(root.path(), &["--dry-run"]).stdout).unwrap();
    let output = run(root.path(), &[]);
    assert_eq!(output.status.code(), Some(0), "{output:?}");
    let written: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(dry["preflight"], written["preflight"]);
    expected.sort_by(|a, b| a.0.cmp(&b.0));
    let rows = sql(
        root.path(),
        r#"import sqlite3,sys,json
c=sqlite3.connect('file:'+sys.argv[1]+'?mode=ro',uri=True)
print(json.dumps(c.execute('SELECT name,body FROM templates ORDER BY name COLLATE BINARY').fetchall()))"#,
    );
    assert_eq!(rows[0][0], "", "the empty stem is a real row");
    assert_eq!(rows, serde_json::to_value(&expected).unwrap());
    // T-S2: absence of default.md must never cause built-in default seeding.
    let other = fixture();
    std::fs::rename(
        other.path().join("source/.orchestry/templates/.md"),
        other.path().join("source/.orchestry/templates/other.md"),
    )
    .unwrap();
    assert_eq!(run(other.path(), &[]).status.code(), Some(0));
    assert_eq!(
        logical(other.path())["templates"],
        serde_json::json!([["other", "synthetic body", 1, 1]])
    );
}

#[test]
fn a_template_that_is_not_utf8_text_is_refused_before_any_write() {
    use std::os::unix::ffi::OsStringExt;
    let mut vectors: Vec<(Vec<u8>, Vec<u8>, &str)> = [
        vec![0xff],
        vec![0xed, 0xa0, 0x80],
        vec![0xe2, 0x82],
        vec![0x80],
    ]
    .into_iter()
    .map(|mut name| {
        name.extend_from_slice(b".md");
        (name, b"x".to_vec(), "utf8")
    })
    .collect();
    vectors.push((b"bad.md".to_vec(), vec![0xff, 0xfe], "utf8"));
    let mut truncated = vec![b'x'; 65_535];
    truncated.push(0xc3);
    vectors.push((b"bad.md".to_vec(), truncated, "utf8"));
    vectors.push((b"bad.md".to_vec(), vec![b'x'; 65_537], "bytes"));
    for (name, bytes, rule) in vectors {
        let root = fixture();
        let path = root
            .path()
            .join("source/.orchestry/templates")
            .join(std::ffi::OsString::from_vec(name));
        std::fs::write(&path, &bytes).unwrap();
        let mut reports = Vec::new();
        for args in [&["--dry-run"][..], &[][..]] {
            let output = run(root.path(), args);
            assert_eq!(output.status.code(), Some(2), "{output:?}");
            let value: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
            assert!(
                value["preflight"]["refusals"]["listed"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|f| f["rule"] == rule)
            );
            assert_eq!(value["imported"], 0);
            assert!(!root.path().join("data").exists());
            assert!(!root.path().join("source/.orch-project").exists());
            assert_eq!(std::fs::read(&path).unwrap(), bytes);
            reports.push(value["preflight"].clone());
        }
        assert_eq!(reports[0], reports[1]);
    }
}

#[test]
fn report_prefix_is_added_after_the_escaped_relative_path_cutoff() {
    let root = fixture();
    let name = format!("{}.md", "\n".repeat(252));
    std::fs::write(
        root.path().join("source/.orchestry/templates").join(name),
        [0xff],
    )
    .unwrap();
    for args in [&["--dry-run"][..], &[][..]] {
        let output = run(root.path(), args);
        assert_eq!(output.status.code(), Some(2), "{output:?}");
        let value: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
        let path = value["preflight"]["refusals"]["listed"][0]["path"]
            .as_str()
            .unwrap();
        assert!(path.starts_with(".orchestry/templates/\\u{a}"), "{path}");
        assert_eq!(path.len(), ".orchestry/".len() + 1024 + '…'.len_utf8());
        assert!(path.ends_with('…'));
        assert!(!path.contains('\n'));
        assert!(!root.path().join("data").exists());
    }
}

#[test]
fn required_live_run_confirmation_refuses_both_modes_before_the_first_write() {
    let root = fixture();
    std::fs::write(root.path().join("source/.orchestry/state.json"), serde_json::to_vec(&serde_json::json!({
        "version":1,"running":{"task":{"run_id":"run","agent_id":"agent","task_id":"task","pid":std::process::id(),
        "started_at":"2025-01-01T00:00:00.000Z","last_event_at":"2025-01-01T00:00:00.000Z"}}
    })).unwrap()).unwrap();
    for args in [
        &["--dry-run", "--assume-stopped", "run"][..],
        &["--assume-stopped", "run"][..],
    ] {
        let output = run(root.path(), args);
        assert_eq!(output.status.code(), Some(2), "{output:?}");
        let value: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
        assert_eq!(value["preflight"]["confirmations"][0]["run_id"], "run");
        assert_eq!(
            value["preflight"]["confirmations"][0]["pid"],
            std::process::id()
        );
        assert_eq!(value["imported"], 0);
        assert!(!root.path().join("data").exists());
    }
}

// Only the computed destination's exact WAL/SHM may undergo SQLite housekeeping.
// Read every table in one transaction, including committed WAL rows. Keep the
// ordinary file snapshot intact until comparison so directory changes are
// allowed only when one of these two entries was created or removed.
fn destination_snapshot(root: &Path) -> (Snapshot, serde_json::Value) {
    let name =
        orch_infra::data_dir::paths::default_name(&root.parent().unwrap().join("source")).unwrap();
    let db = root.join(name).join("orch.db");
    let rows = if db.exists() {
        let output = std::process::Command::new("/usr/bin/python3")
            .env_clear()
            .args(["-I", "-c", r#"
import sqlite3,json,sys
c=sqlite3.connect('file:'+sys.argv[1]+'?mode=ro',uri=True)
c.execute('BEGIN')
out={}
for (name,) in c.execute("SELECT name FROM sqlite_master WHERE type='table' ORDER BY name").fetchall():
    quoted='"'+name.replace('"','""')+'"'
    rows=[[{'blob':v.hex()} if isinstance(v,bytes) else v for v in row] for row in c.execute('SELECT * FROM '+quoted)]
    out[name]=sorted(rows,key=lambda r:json.dumps(r,sort_keys=True))
print(json.dumps(out,sort_keys=True))
"#])
            .arg(db).output().unwrap();
        assert!(output.status.success(), "{output:?}");
        serde_json::from_slice(&output.stdout).unwrap()
    } else {
        serde_json::Value::Null
    };
    (snapshot(root), rows)
}

#[track_caller]
fn assert_destination_eq(
    actual: (Snapshot, serde_json::Value),
    expected: &(Snapshot, serde_json::Value),
    root: &Path,
) {
    assert_eq!(actual.1, expected.1, "destination logical rows changed");
    let mut actual = actual.0;
    let mut expected = expected.0.clone();
    let parent = std::path::PathBuf::from(
        orch_infra::data_dir::paths::default_name(&root.parent().unwrap().join("source")).unwrap(),
    );
    if expected.contains_key(&parent.join("orch.db")) {
        let mut inventory_changed = false;
        for name in ["orch.db-wal", "orch.db-shm"] {
            let path = parent.join(name);
            let a = actual.remove(&path);
            let e = expected.remove(&path);
            // Housekeeping never authorizes a symlink, directory or hard link.
            for entry in [&a, &e].into_iter().flatten() {
                assert_eq!(
                    entry.1[2] & nix::libc::S_IFMT as i128,
                    nix::libc::S_IFREG as i128
                );
                assert_eq!(entry.1[3], 1);
            }
            inventory_changed |= a.is_some() != e.is_some();
        }
        if inventory_changed {
            // Only this directory's size/write times can reflect sidecar entries;
            // retain its device, inode, mode, link count, uid and gid.
            actual.get_mut(&parent).unwrap().1[6..].fill(0);
            expected.get_mut(&parent).unwrap().1[6..].fill(0);
        }
    }
    assert_eq!(actual, expected, "destination files or metadata changed");
}

// T21.R65.b: one invented project that holds the problem classes of R65 which can
// stand together. Entries that stop the import are removed again by `admit`.
const OVER_64_KIB: usize = 70_000;
const STAMP: &str = "2025-01-01T00:00:00.000Z";

fn put(root: &Path, path: &str, body: impl AsRef<[u8]>) {
    let path = root.join("source/.orchestry").join(path);
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    fs::write(path, body).unwrap();
}

fn synthetic_task(id: &str, status: &str, description: &str) -> Value {
    serde_json::json!({
        "id": id, "title": "synthetic", "description": description, "status": status,
        "priority": 1, "attempts": 0, "max_attempts": 3,
        "created_at": STAMP, "updated_at": STAMP,
    })
}

fn synthetic_message(id: &str, body: &str) -> Value {
    serde_json::json!({
        "id": id, "channel": "broadcast", "from_agent_id": "agt_auto",
        "subject": "synthetic", "body": body, "created_at": STAMP, "status": "delivered",
    })
}

fn synthetic_context(key: &str, value: &str) -> Value {
    serde_json::json!({"key": key, "value": value, "created_at": STAMP, "updated_at": STAMP})
}

fn running(run: &str, task: &str, pid: u32) -> Value {
    serde_json::json!({
        "run_id": run, "agent_id": "agt_auto", "task_id": task, "pid": pid,
        "started_at": STAMP, "last_event_at": STAMP,
    })
}

fn state(running: Value) -> String {
    serde_json::json!({
        "version": 1, "running": running, "claimed": ["alpha"],
        "retry_queue": [{"task_id": "beta", "attempt": 1, "due_at": "soon", "error": "synthetic"}],
    })
    .to_string()
}

// Above Linux's largest possible pid, so it never names a process.
const NO_SUCH_PID: u32 = i32::MAX as u32;

fn problem_corpus(root: &Path) {
    put(
        root,
        "config.yml",
        "scheduling: {max_concurrent_agents: 2}\nfuture_setting: synthetic\n",
    );

    let mut alpha = synthetic_task("alpha", "in_progress", &"d".repeat(OVER_64_KIB));
    alpha["attachments"] = serde_json::json!(["present.txt", "absent.txt"]);
    put(root, "tasks/alpha.yml", alpha.to_string());
    let beta = synthetic_task("beta", "todo", "invented");
    put(root, "tasks/beta.yml", beta.to_string());
    let upper = synthetic_task("DUP", "todo", "invented");
    put(root, "tasks/DUP.yml", upper.to_string());
    let lower = synthetic_task("dup", "todo", "invented");
    put(root, "tasks/dup.yml", lower.to_string());
    put(root, "tasks/broken.yml", "{");
    let mut stale = alpha.clone();
    stale["title"] = "stale index copy".into();
    let ghost = synthetic_task("ghost", "todo", "invented");
    put(
        root,
        "tasks/_index.json",
        serde_json::json!([stale, upper, lower, ghost]).to_string(),
    );

    // An automatic policy; the directory has no index.
    let mut agent = orch_core::test_support::make_agent();
    agent.id = "agt_auto".into();
    agent.config.approval_policy = Some(orch_domain::ApprovalPolicy::Auto);
    put(
        root,
        "agents/agt_auto.yml",
        serde_yaml_ng::to_string(&agent).unwrap(),
    );

    let goal = serde_json::json!({
        "id": "goal_one", "title": "synthetic", "description": "invented",
        "status": "paused", "created_at": STAMP,
    });
    put(root, "goals/goal_one.yml", goal.to_string());
    put(
        root,
        "goals/deep.yml",
        format!("id: deep\nnest: {}{}\n", "[".repeat(80), "]".repeat(80)),
    );
    put(
        root,
        "goals/_index.json",
        serde_json::json!([goal, goal]).to_string(),
    );

    let team = serde_json::json!({
        "id": "team_one", "name": "synthetic", "status": "active",
        "members": [{"agent_id": "agt_auto", "role": "lead", "joined_at": STAMP}],
        "task_pool": [], "lead_agent_id": "agt_auto",
        "created_at": STAMP, "updated_at": STAMP,
        "config": {"auto_claim": true, "message_ttl_ms": 1000},
    });
    put(root, "teams/team_one.yml", team.to_string());

    let message = synthetic_message("msg_one", &"m".repeat(OVER_64_KIB));
    put(root, "messages/msg_one.json", message.to_string());
    put(root, "messages/_index.json", "[{}]");

    let context = synthetic_context("notes", &"c".repeat(OVER_64_KIB));
    put(root, "context/notes.json", context.to_string());
    put(
        root,
        "context/_index.json",
        serde_json::json!([context]).to_string(),
    );

    put(
        root,
        "runs/run_one.json",
        serde_json::json!({
            "id": "run_one", "task_id": "alpha", "agent_id": "agt_auto", "attempt": 1,
            "status": "running", "started_at": STAMP, "pid": NO_SUCH_PID,
            "workspace_path": "/never/open", "prompt": "synthetic",
        })
        .to_string(),
    );
    put(
        root,
        "runs/run_one.jsonl",
        format!(
            "{{\"timestamp\":\"{STAMP}\",\"type\":\"command_run\",\"data\":\"x\"}}\nnot json\n"
        ),
    );

    put(root, "templates/good.md", "synthetic body");
    put(root, "templates/big.md", vec![b'x'; 65_537]);
    put(root, "templates/bad.md", [0xff]);

    put(root, "attachments/alpha/present.txt", "present");
    put(root, "attachments/alpha/extra.txt", "undeclared");
    put(root, "attachments/nobody/file.txt", "orphan");

    for directory in [
        "workspaces/alpha",
        "workspaces/orphan",
        "workspaces/BETA",
        "logs",
    ] {
        fs::create_dir_all(root.join("source/.orchestry").join(directory)).unwrap();
    }
    put(root, "stray.txt", "no rule");

    let mut remote = running("run_peer", "dup", NO_SUCH_PID);
    remote["remote"] = serde_json::json!({"alias": "synthetic-peer", "exec_key": "synthetic"});
    // The test's own process is the live one; the check only asks whether it exists.
    put(
        root,
        "state.json",
        state(serde_json::json!({
            "alpha": running("run_one", "alpha", NO_SUCH_PID),
            "beta": running("run_live", "beta", std::process::id()),
            "dup": remote,
        })),
    );
}

/// Removes every entry of `problem_corpus` that stops the import, and nothing else.
fn admit(root: &Path) {
    let base = root.join("source/.orchestry");
    for file in [
        "tasks/broken.yml",
        "tasks/DUP.yml",
        "goals/deep.yml",
        "goals/_index.json",
        "messages/_index.json",
        "templates/big.md",
        "templates/bad.md",
    ] {
        fs::remove_file(base.join(file)).unwrap();
    }
    fs::remove_dir(base.join("workspaces/BETA")).unwrap();
    put(
        root,
        "state.json",
        state(serde_json::json!({"alpha": running("run_one", "alpha", NO_SUCH_PID)})),
    );
}

type Row = (String, String, Value, Value);

/// `(rule, path, limit, observed)` of one report list, sorted. Nothing may be cut.
fn findings(report: &Value, list: &str) -> Vec<Row> {
    assert_eq!(report["preflight"][list]["more"], 0, "{list} is complete");
    let mut rows: Vec<Row> = report["preflight"][list]["listed"]
        .as_array()
        .unwrap()
        .iter()
        .map(|f| {
            (
                f["rule"].as_str().unwrap().to_owned(),
                f["path"].as_str().unwrap().to_owned(),
                f["limit"].clone(),
                f["observed"].clone(),
            )
        })
        .collect();
    rows.sort_by_key(|row| format!("{row:?}"));
    rows
}

fn expected(rows: &[(&str, &str, Value, Value)]) -> Vec<Row> {
    let mut rows: Vec<Row> = rows
        .iter()
        .map(|(rule, path, limit, observed)| {
            (
                (*rule).to_owned(),
                (*path).to_owned(),
                limit.clone(),
                observed.clone(),
            )
        })
        .collect();
    rows.sort_by_key(|row| format!("{row:?}"));
    rows
}

fn dry_run(root: &Path, exit: i32) -> Value {
    let source = snapshot(&root.join("source"));
    let output = run(root, &["--dry-run"]);
    assert_eq!(output.status.code(), Some(exit), "{output:?}");
    assert!(!root.join("data").exists(), "a dry run creates nothing");
    assert_eq!(snapshot(&root.join("source")), source);
    serde_json::from_slice(&output.stdout).unwrap()
}

// A class listed under `refusals` stops the import; one under `notes` does not.
#[test]
fn dry_run_report_lists_every_problem_class() {
    use serde_json::json;
    let root = tempfile::tempdir().unwrap();
    problem_corpus(root.path());
    let none = Value::Null;
    let report = dry_run(root.path(), 2);

    assert_eq!(
        findings(&report, "refusals"),
        expected(&[
            (
                "unreadable",
                ".orchestry/tasks/broken.yml",
                none.clone(),
                none.clone()
            ),
            (
                "id_alias",
                ".orchestry/tasks/dup.yml",
                none.clone(),
                json!("DUP")
            ),
            ("depth", ".orchestry/goals/deep.yml", json!(64), json!("65")),
            (
                "index_duplicate",
                ".orchestry/goals/_index.json",
                none.clone(),
                json!("goal_one")
            ),
            (
                "index_entry",
                ".orchestry/messages/_index.json",
                none.clone(),
                none.clone()
            ),
            (
                "utf8",
                ".orchestry/templates/bad.md",
                none.clone(),
                none.clone()
            ),
            (
                "bytes",
                ".orchestry/templates/big.md",
                json!(65_536),
                json!("65537")
            ),
            (
                "workspace_alias",
                ".orchestry/workspaces/BETA",
                none.clone(),
                json!("beta")
            ),
            (
                "in_flight_live",
                ".orchestry/state.json",
                none.clone(),
                none.clone()
            ),
            (
                "in_flight_remote",
                ".orchestry/state.json",
                none.clone(),
                none.clone()
            ),
        ])
    );
    // The two in-flight refusals name the run each of them is about.
    let detail_of = |rule: &str| {
        report["preflight"]["refusals"]["listed"]
            .as_array()
            .unwrap()
            .iter()
            .find(|f| f["rule"] == rule)
            .unwrap()["detail"]
            .as_str()
            .unwrap()
            .to_owned()
    };
    assert!(detail_of("in_flight_live").contains("run run_live; task beta"));
    assert!(detail_of("in_flight_remote").contains("run run_peer; task dup"));

    let notes = [
        (
            "index_differs",
            ".orchestry/tasks/_index.json",
            none.clone(),
            json!("alpha"),
        ),
        (
            "index_unlisted",
            ".orchestry/tasks/_index.json",
            none.clone(),
            json!("beta"),
        ),
        (
            "index_missing_file",
            ".orchestry/tasks/_index.json",
            none.clone(),
            json!("ghost"),
        ),
        (
            "dangling_reference",
            ".orchestry/tasks/alpha.yml",
            none.clone(),
            none.clone(),
        ),
        (
            "index_unreadable",
            ".orchestry/agents/_index.json",
            none.clone(),
            none.clone(),
        ),
        (
            "unknown_config",
            ".orchestry/config.yml",
            none.clone(),
            json!("future_setting"),
        ),
        (
            "preapproval_confirmation",
            ".orchestry/config.yml",
            none.clone(),
            none.clone(),
        ),
        (
            "run_event_gaps",
            ".orchestry/runs/run_one.jsonl",
            none.clone(),
            json!("1"),
        ),
        (
            "dangling_reference",
            ".orchestry/attachments/alpha/extra.txt",
            none.clone(),
            none.clone(),
        ),
        (
            "dangling_reference",
            ".orchestry/attachments/nobody",
            none.clone(),
            none.clone(),
        ),
        (
            "dangling_reference",
            ".orchestry/attachments/nobody/file.txt",
            none.clone(),
            none.clone(),
        ),
        (
            "workspace_unclaimed",
            ".orchestry/workspaces/orphan",
            none.clone(),
            none.clone(),
        ),
        (
            "not_imported",
            ".orchestry/stray.txt",
            none.clone(),
            none.clone(),
        ),
        (
            "state_metadata",
            ".orchestry/state.json",
            none.clone(),
            none.clone(),
        ),
        (
            "state_retry_unparseable",
            ".orchestry/state.json",
            none.clone(),
            json!("0"),
        ),
        (
            "field_over_64_kib",
            ".orchestry/tasks/alpha.yml",
            json!(65_536),
            json!("70000"),
        ),
        (
            "field_over_64_kib",
            ".orchestry/messages/msg_one.json",
            json!(65_536),
            json!("70000"),
        ),
        (
            "field_over_64_kib",
            ".orchestry/context/notes.json",
            json!(65_536),
            json!("70000"),
        ),
    ];
    assert_eq!(findings(&report, "notes"), expected(&notes));

    let counts = json!({
        "entries": 42, "tasks": 4, "agents": 1, "goals": 1, "teams": 1, "messages": 1,
        "context": 1, "runs": 1, "uncounted_runs": 0, "run_event_files": 1, "run_events": 1,
        "run_event_gaps": 1, "templates": 1, "attachment_dirs": 2, "attachments": 3,
        "attachment_bytes": 23, "indexes": 4, "workspaces_listed": 3, "left_in_place": 1,
        "running": 3, "claimed": 1, "retry_entries": 1, "retry_duplicate_entries": 0,
        "retry_unparseable_deadlines": 1, "retry_pre_epoch_deadlines": 0,
        "retry_rounded_deadlines": 0, "in_flight_to_close": 1,
    });
    assert_eq!(report["preflight"]["counts"], counts);
    assert_eq!(report["preflight"]["run_cap"], 2);
    assert_eq!(report["preflight"]["run_cap_default"], false);
    assert_eq!(
        report["preflight"]["preapproval_requires_confirmation"],
        true
    );
    assert_eq!(
        report["preflight"]["legacy_config_bytes"],
        json!({"future_setting": "synthetic"}).to_string().len()
    );

    // The space needed belongs to a source that the check admits: the same
    // project without the entries that stop the import.
    admit(root.path());
    let report = dry_run(root.path(), 0);
    assert_eq!(findings(&report, "refusals"), expected(&[]));
    assert_eq!(report["preflight"]["counts"]["in_flight_to_close"], 1);
    let detail = report["detail"].as_str().unwrap();
    let (_, space) = detail.split_once("space needed: ").expect(detail);
    let bytes: Vec<u64> = space
        .split(|c: char| !c.is_ascii_digit())
        .filter_map(|word| word.parse().ok())
        .collect();
    let [data, floor, estimate, workspaces] = bytes[..] else {
        panic!("four sizes: {detail}");
    };
    assert_eq!(data, floor + estimate, "{detail}");
    assert!(floor >= 5 << 30 && estimate > 0, "{detail}");
    // Both directories are on one volume here.
    assert_eq!(workspaces, floor, "{detail}");

    // A config.yml that 1.0 read as its defaults is its own class.
    put(root.path(), "config.yml", "null\n");
    let report = dry_run(root.path(), 2);
    assert_eq!(
        findings(&report, "refusals"),
        expected(&[(
            "unreadable",
            ".orchestry/config.yml",
            none.clone(),
            none.clone()
        )])
    );
    let detail = report["preflight"]["refusals"]["listed"][0]["detail"]
        .as_str()
        .unwrap();
    assert!(detail.contains("1.0 read"), "{detail}");
}

// R65 and R97: a text over 64 KiB goes on, and the dry run lists it.
#[test]
fn dry_run_report_lists_every_field_over_64_kib() {
    use serde_json::json;
    let root = tempfile::tempdir().unwrap();
    let long = "x".repeat(OVER_64_KIB);
    let mut task = synthetic_task("long", "todo", &long);
    task["title"] = "t".repeat(OVER_64_KIB).into();
    put(root.path(), "tasks/long.yml", task.to_string());
    // The limit is in bytes, and a text of exactly that length stays in the row.
    let above = synthetic_task("above", "todo", &"x".repeat(65_537));
    put(root.path(), "tasks/above.yml", above.to_string());
    let at_limit = synthetic_task("at_limit", "todo", &"x".repeat(65_536));
    put(root.path(), "tasks/at_limit.yml", at_limit.to_string());
    let message = synthetic_message("msg_long", &long);
    put(root.path(), "messages/msg_long.json", message.to_string());
    let context = synthetic_context("long", &long);
    put(root.path(), "context/long.json", context.to_string());
    let state = json!({
        "version": 1, "running": {}, "claimed": [],
        "retry_queue": [{"task_id": "long", "attempt": 1, "due_at": STAMP, "error": long}],
    });
    put(root.path(), "state.json", state.to_string());
    let report = dry_run(root.path(), 0);
    let over = |path: &'static str| {
        let observed = json!(OVER_64_KIB.to_string());
        ("field_over_64_kib", path, json!(65_536), observed)
    };
    assert_eq!(
        findings(&report, "notes")
            .into_iter()
            .filter(|note| note.0 == "field_over_64_kib")
            .collect::<Vec<_>>(),
        expected(&[
            (
                "field_over_64_kib",
                ".orchestry/tasks/above.yml",
                json!(65_536),
                json!("65537"),
            ),
            over(".orchestry/state.json"),
            over(".orchestry/tasks/long.yml"),
            over(".orchestry/tasks/long.yml"),
            over(".orchestry/messages/msg_long.json"),
            over(".orchestry/context/long.json"),
        ])
    );
    let listed = report["preflight"]["notes"]["listed"].as_array().unwrap();
    let mut details: Vec<&str> = listed
        .iter()
        .filter(|f| f["rule"] == "field_over_64_kib")
        .map(|f| f["detail"].as_str().unwrap())
        .collect();
    details.sort();
    // The report names the field and never carries its text.
    assert!(!report.to_string().contains(&"x".repeat(100)));
    assert_eq!(
        details,
        [
            "field /body is stored as a blob",
            "field /description is stored as a blob",
            "field /description is stored as a blob",
            "field /retry_queue/0/error is stored as a blob",
            "field /title is stored as a blob",
            "field /value is stored as a blob",
        ]
    );
}

// R65: "every dangling reference", not only an attachment's.
#[test]
fn dry_run_report_lists_a_dangling_task_dependency() {
    let root = tempfile::tempdir().unwrap();
    let mut task = synthetic_task("waiting", "todo", "invented");
    // `zz_later` is listed after `waiting`: a forward reference is not dangling.
    task["depends_on"] = serde_json::json!(["task_missing", "zz_later", "a-b", "a"]);
    put(root.path(), "tasks/waiting.yml", task.to_string());
    for id in ["zz_later", "a-b", "a"] {
        let other = synthetic_task(id, "todo", "invented");
        put(root.path(), &format!("tasks/{id}.yml"), other.to_string());
    }
    let report = dry_run(root.path(), 0);
    let dangling: Vec<Row> = findings(&report, "notes")
        .into_iter()
        .filter(|note| note.0 == "dangling_reference")
        .collect();
    assert_eq!(
        dangling,
        expected(&[(
            "dangling_reference",
            ".orchestry/tasks/waiting.yml",
            Value::Null,
            serde_json::json!("task_missing"),
        )])
    );
}
