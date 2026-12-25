//! Exercise the real CLI with a private source, PTY, and captured stdout.
#![cfg(target_os = "linux")]

use nix::fcntl::{FcntlArg, Flock, FlockArg, OFlag, fcntl};
use nix::sys::signal::{Signal, kill};
use nix::unistd::Pid;
use portable_pty::{PtySize, native_pty_system};
use serde_json::{Value, json};
use std::fs::{self, File, OpenOptions};
use std::io::{PipeReader, Read, Write};
use std::os::unix::fs::{OpenOptionsExt, symlink};
use std::os::unix::net::UnixListener;
use std::os::unix::process::CommandExt;
use std::path::PathBuf;
use std::process::{Child, Command, ExitStatus, Stdio};
use std::sync::mpsc::{Receiver, channel};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

const TIME: &str = "2025-01-01T00:00:00.000Z";
const QUESTION: &str = "Type exactly 'confirm import'";
const ANSWER: &[u8] = b"confirm import\n";
const WAIT: Duration = Duration::from_secs(45);
const EXIT_AFTER_SIGNAL: Duration = Duration::from_secs(5);
const NAMED: &[&str] = &["--assume-stopped", "run_named"];

struct Project {
    root: tempfile::TempDir,
    legacy: PathBuf,
}

impl Project {
    fn new() -> Self {
        let root = tempfile::tempdir().unwrap();
        let legacy = root.path().join("source/.orchestry");
        fs::create_dir_all(&legacy).unwrap();
        let project = Self { root, legacy };
        fs::write(project.legacy.join(".daemon-owner.lock"), "fixture owner\n").unwrap();
        project.put(
            "tasks/tsk_named.yml",
            json!({"id":"tsk_named","title":"Synthetic task","description":"fixture",
                "status":"in_progress","priority":2,"attempts":1,"max_attempts":3,
                "created_at":TIME,"updated_at":TIME}),
        );
        project.put(
            "runs/run_named.json",
            json!({"id":"run_named","task_id":"tsk_named","agent_id":"agt_local",
                "attempt":1,"status":"running","started_at":TIME,"workspace_path":"/never/open",
                "prompt":"synthetic"}),
        );
        project.agent("manual");
        project.state(json!({"tsk_named": running(std::process::id())}));
        project
    }

    fn put(&self, name: &str, value: Value) {
        let path = self.legacy.join(name);
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(path, value.to_string()).unwrap();
    }

    fn agent(&self, policy: &str) {
        self.put(
            "agents/agt_local.yml",
            json!({"id":"agt_local","name":"synthetic","adapter":"shell","status":"running",
                "current_task":"tsk_named","config":{"approval_policy":policy},
                "stats":{"tasks_completed":0,"tasks_failed":0,"total_runs":0,"total_runtime_ms":0}}),
        );
    }

    fn state(&self, entries: Value) {
        self.put("state.json", json!({"version":1,"running":entries}));
    }

    fn assert_no_destination(&self) {
        assert!(!self.root.path().join("data").exists());
        assert!(!self.root.path().join("source/.orch-project").exists());
    }

    fn launch(&self, args: &[&str], tty_in: bool, tty_err: bool, output: Option<Stdio>) -> Import {
        let root = self.root.path();
        let pair = native_pty_system().openpty(PtySize::default()).unwrap();
        let tty = pair.master.tty_name().unwrap();
        let reader = pair.master.try_clone_reader().unwrap();
        let writer = pair.master.take_writer().unwrap();
        let slave = || {
            OpenOptions::new()
                .read(true)
                .write(true)
                .custom_flags(nix::libc::O_NOCTTY)
                .open(&tty)
                .unwrap()
        };
        let stdout = root.join("stdout");
        let stderr = root.join("stderr");
        let input = if tty_in {
            slave().into()
        } else {
            Stdio::null()
        };
        let error: Stdio = if tty_err {
            slave().into()
        } else {
            File::create(&stderr).unwrap().into()
        };
        let child = Command::new(env!("CARGO_BIN_EXE_orch"))
            .env_clear()
            .env("HOME", root.join("home"))
            .env("TMPDIR", root)
            .env("XDG_CONFIG_HOME", root.join("config"))
            .env("XDG_CACHE_HOME", root.join("cache"))
            .env("XDG_DATA_HOME", root.join("xdg-data"))
            .env("XDG_STATE_HOME", root.join("state"))
            .env("XDG_RUNTIME_DIR", root.join("runtime"))
            .env("ORCHESTRY_GLOBAL_CONFIG_PATH", root.join("global.yml"))
            .env("ORCH_DATA_HOME", root.join("data"))
            .env("ORCH_SOCKET", root.join("socket"))
            .current_dir(root)
            .args(["--json", "import", "--from", "source"])
            .args(args)
            .process_group(0)
            .stdin(input)
            .stdout(output.unwrap_or_else(|| File::create(&stdout).unwrap().into()))
            .stderr(error)
            .spawn()
            .unwrap();
        drop(pair);
        let (send, receive) = channel();
        let reader = thread::spawn(move || {
            let mut reader = reader;
            let mut buffer = [0; 1024];
            while let Ok(n @ 1..) = reader.read(&mut buffer) {
                if send.send(buffer[..n].to_vec()).is_err() {
                    break;
                }
            }
        });
        Import {
            child,
            stdout,
            stderr,
            writer,
            reader: Some(reader),
            receive,
            transcript: Vec::new(),
        }
    }
}

fn running(pid: u32) -> Value {
    json!({"run_id":"run_named","agent_id":"agt_local","task_id":"tsk_named","pid":pid,
        "started_at":TIME,"last_event_at":TIME})
}

fn full_stdout() -> (PipeReader, Stdio) {
    let (reader, mut writer) = std::io::pipe().unwrap();
    let flags = OFlag::from_bits_retain(fcntl(&writer, FcntlArg::F_GETFL).unwrap());
    fcntl(&writer, FcntlArg::F_SETFL(flags | OFlag::O_NONBLOCK)).unwrap();
    let capacity = fcntl(&writer, FcntlArg::F_GETPIPE_SZ).unwrap();
    let bytes = vec![b'x'; usize::try_from(capacity).unwrap()];
    writer.write_all(&bytes).unwrap();
    assert_eq!(
        writer.write(b"x").unwrap_err().kind(),
        std::io::ErrorKind::WouldBlock
    );
    fcntl(&writer, FcntlArg::F_SETFL(flags)).unwrap();
    (reader, writer.into())
}

struct Import {
    child: Child,
    stdout: PathBuf,
    stderr: PathBuf,
    writer: Box<dyn Write + Send>,
    reader: Option<JoinHandle<()>>,
    receive: Receiver<Vec<u8>>,
    transcript: Vec<u8>,
}

impl Import {
    fn question(&mut self) -> String {
        let deadline = Instant::now() + WAIT;
        while !String::from_utf8_lossy(&self.transcript).contains(QUESTION) {
            let bytes = self
                .receive
                .recv_timeout(deadline.saturating_duration_since(Instant::now()))
                .unwrap_or_else(|err| {
                    panic!(
                        "{err}: {}\n{}",
                        String::from_utf8_lossy(&self.transcript),
                        fs::read_to_string(&self.stdout).unwrap_or_default()
                    )
                });
            self.transcript.extend(bytes);
        }
        if self.stdout.exists() {
            assert_eq!(fs::metadata(&self.stdout).unwrap().len(), 0);
        }
        String::from_utf8(self.transcript.clone()).unwrap()
    }

    fn answer(&mut self, bytes: &[u8]) {
        self.writer.write_all(bytes).unwrap();
    }

    fn wait(&mut self, bound: Duration) -> ExitStatus {
        let deadline = Instant::now() + bound;
        loop {
            if let Some(status) = self.child.try_wait().unwrap() {
                return status;
            }
            assert!(Instant::now() < deadline, "import child timed out");
            thread::sleep(Duration::from_millis(10));
        }
    }

    fn wait_for_stdout_stall(&mut self) {
        let tasks = format!("/proc/{}/task", self.child.id());
        let deadline = Instant::now() + WAIT;
        loop {
            assert!(
                self.child.try_wait().unwrap().is_none(),
                "import exited before the final write stalled"
            );
            let blocked = fs::read_dir(&tasks).unwrap().flatten().any(|task| {
                fs::read_to_string(task.path().join("wchan"))
                    .is_ok_and(|name| name.contains("pipe_write"))
            });
            if blocked {
                return;
            }
            assert!(
                Instant::now() < deadline,
                "no import thread blocked in the full stdout pipe"
            );
            thread::sleep(Duration::from_millis(10));
        }
    }

    fn finish(mut self, code: i32, asked: bool) -> Value {
        let status = self.wait(WAIT);
        self.join_reader();
        for bytes in self.receive.try_iter() {
            self.transcript.extend(bytes);
        }
        let tty = String::from_utf8_lossy(&self.transcript);
        let stderr = fs::read_to_string(&self.stderr).unwrap_or_default();
        let stdout = fs::read_to_string(&self.stdout).unwrap();
        assert_eq!(status.code(), Some(code), "{stdout}\n{tty}\n{stderr}");
        assert_eq!(tty.matches(QUESTION).count(), usize::from(asked), "{tty}");
        assert!(!stderr.contains(QUESTION), "{stderr}");
        let value: Value = serde_json::from_str(&stdout).unwrap();
        assert_eq!(value["exit_code"], code);
        value
    }

    fn join_reader(&mut self) {
        if let Some(reader) = self.reader.take() {
            reader.join().unwrap();
        }
    }
}

impl Drop for Import {
    fn drop(&mut self) {
        if self.child.try_wait().ok().flatten().is_none() {
            let _ = self.child.kill();
            let _ = self.child.wait();
        }
        self.join_reader();
    }
}

#[test]
fn fixed_phrase_restarts_after_unlock_and_covers_a_changed_named_pid_and_preapproval() {
    let project = Project::new();
    let mut import = project.launch(NAMED, true, true, None);
    let prompt = import.question();
    assert!(prompt.contains("run \"run_named\", task \"tsk_named\""));
    assert!(prompt.contains(&format!("PID {}: the process", std::process::id())));
    assert!(prompt.contains("even if its PID or finding changes"));
    assert!(prompt.contains("implicit trust of agents"));
    project.assert_no_destination();
    {
        let _lock = Flock::lock(
            File::open(project.legacy.join(".daemon-owner.lock")).unwrap(),
            FlockArg::LockExclusiveNonblock,
        )
        .expect("the first pass released the source lock before prompting");
        project.state(json!({"tsk_named": running(import.child.id())}));
        project.agent("auto");
    }
    let changed_pid = import.child.id();
    import.answer(ANSWER);
    let result = import.finish(0, true);
    assert_eq!(result["preflight"]["confirmations"][0]["pid"], changed_pid);
    assert_eq!(result["preflight"]["assumed_stopped"], json!(["run_named"]));
    assert_eq!(
        result["preflight"]["preapproval_requires_confirmation"],
        true
    );
    assert!(
        result["detail"]
            .as_str()
            .unwrap()
            .contains("preapproval enabled")
    );
}

#[test]
fn wrong_partial_and_eof_answers_leave_the_source_unimported() {
    // On a canonical PTY the first VEOF releases the matching prefix and the
    // second delivers EOF on the now-empty line.
    for answer in [
        b"confirm import \n".as_slice(),
        b"confirm im\x04\x04",
        b"\x04",
    ] {
        let project = Project::new();
        let mut import = project.launch(NAMED, true, true, None);
        import.question();
        import.answer(answer);
        let report = import.finish(2, true);
        assert_eq!(report["preflight"]["assumed_stopped"], json!([]));
        project.assert_no_destination();
    }
}

#[test]
fn interrupt_and_terminate_cancel_the_question() {
    for signal in [Signal::SIGINT, Signal::SIGTERM] {
        let project = Project::new();
        let mut import = project.launch(NAMED, true, true, None);
        import.question();
        kill(Pid::from_raw(import.child.id() as i32), signal).unwrap();
        import.finish(2, true);
        project.assert_no_destination();
    }
}

#[test]
fn both_signals_exit_when_the_final_stdout_pipe_is_full() {
    for signal in [Signal::SIGINT, Signal::SIGTERM] {
        for (answer, status) in [(b"no\n".as_slice(), 2), (ANSWER, 0)] {
            let project = Project::new();
            let (_unread, stdout) = full_stdout();
            let mut import = project.launch(NAMED, true, true, Some(stdout));
            import.question();
            import.answer(answer);
            import.wait_for_stdout_stall();
            if status == 0 {
                assert!(project.root.path().join("source/.orch-project").is_file());
            } else {
                project.assert_no_destination();
            }
            kill(Pid::from_raw(import.child.id() as i32), signal).unwrap();
            assert_eq!(
                import.wait(EXIT_AFTER_SIGNAL).code(),
                Some(status),
                "{signal}"
            );
        }
    }
}

#[test]
fn dry_run_redirection_and_hard_refusals_do_not_prompt() {
    for (args, tty_in, tty_err) in [
        (NAMED, false, true),
        (NAMED, true, false),
        (NAMED, false, false),
        (
            &["--dry-run", "--assume-stopped", "run_named"][..],
            true,
            true,
        ),
        (
            &[
                "--assume-stopped",
                "run_named",
                "--assume-stopped",
                "missing",
            ][..],
            true,
            true,
        ),
        (
            &["--assume-stopped", "run_named", "--memory-limit-bytes", "1"][..],
            true,
            true,
        ),
    ] {
        let project = Project::new();
        project.launch(args, tty_in, tty_err, None).finish(2, false);
        project.assert_no_destination();
    }
    let project = Project::new();
    fs::write(project.legacy.join("config.yml"), "null").unwrap();
    project.launch(NAMED, true, true, None).finish(2, false);
    project.assert_no_destination();
    let project = Project::new();
    project
        .launch(
            &["--dry-run", "--yes", "--assume-stopped", "run_named"],
            true,
            true,
            None,
        )
        .finish(0, false);
    project.assert_no_destination();
    project.state(json!({"tsk_named": running(0)}));
    project.agent("auto");
    let refused = project.launch(NAMED, true, true, None).finish(2, false);
    assert!(
        refused["detail"]
            .as_str()
            .unwrap()
            .contains("owner confirmation of preapproval")
    );
    project.assert_no_destination();
}

#[test]
fn yes_confirms_without_asking() {
    let project = Project::new();
    let result = project
        .launch(
            &["--assume-stopped", "run_named", "--yes"],
            true,
            true,
            None,
        )
        .finish(0, false);
    assert_eq!(result["preflight"]["assumed_stopped"], json!(["run_named"]));
}

#[test]
fn an_explicitly_named_run_that_becomes_live_is_covered_without_a_second_question() {
    let project = Project::new();
    let read = |name| {
        serde_json::from_slice::<Value>(&fs::read(project.legacy.join(name)).unwrap()).unwrap()
    };
    let mut task = read("tasks/tsk_named.yml");
    task["id"] = json!("tsk_other");
    project.put("tasks/tsk_other.yml", task);
    let mut run = read("runs/run_named.json");
    run["id"] = json!("run_other");
    run["task_id"] = json!("tsk_other");
    run["agent_id"] = json!("agt_other");
    project.put("runs/run_other.json", run);
    let mut agent = read("agents/agt_local.yml");
    agent["id"] = json!("agt_other");
    agent["name"] = json!("other");
    agent["current_task"] = json!("tsk_other");
    project.put("agents/agt_other.yml", agent);
    let mut other = running(0);
    other["run_id"] = json!("run_other");
    other["task_id"] = json!("tsk_other");
    other["agent_id"] = json!("agt_other");
    project.state(json!({"tsk_named": running(std::process::id()), "tsk_other": other}));
    let mut import = project.launch(
        &[
            "--assume-stopped",
            "run_named",
            "--assume-stopped",
            "run_other",
        ],
        true,
        true,
        None,
    );
    let prompt = import.question();
    assert!(prompt.contains("\"run_named\""));
    assert!(!prompt.contains("\"run_other\""));
    other["pid"] = json!(import.child.id());
    project.state(json!({"tsk_named": running(std::process::id()), "tsk_other": other}));
    import.answer(ANSWER);
    let result = import.finish(0, true);
    let names = result["preflight"]["assumed_stopped"].as_array().unwrap();
    assert_eq!(names.len(), 2);
    assert!(names.contains(&json!("run_named")) && names.contains(&json!("run_other")));
    assert_eq!(
        result["preflight"]["confirmations"]
            .as_array()
            .unwrap()
            .len(),
        2
    );
}

#[test]
fn new_unnamed_local_remote_and_missing_names_refuse_the_second_pass() {
    for rule in [
        "in_flight_live",
        "in_flight_remote",
        "assume_stopped_unknown",
    ] {
        let project = Project::new();
        let mut import = project.launch(NAMED, true, true, None);
        import.question();
        let mut entries = json!({"tsk_named":running(std::process::id())});
        let mut extra = running(std::process::id());
        extra["run_id"] = json!("run_other");
        extra["task_id"] = json!("tsk_other");
        match rule {
            "in_flight_live" => entries["tsk_other"] = extra,
            "in_flight_remote" => {
                extra["remote"] = json!({"alias":"peer","exec_key":"run_other",
                    "phase":"dispatched"});
                entries["tsk_other"] = extra;
            }
            _ => entries = json!({}),
        }
        project.state(entries);
        import.answer(ANSWER);
        let result = import.finish(2, true);
        assert_eq!(
            result["preflight"]["refusals"]["listed"][0]["rule"], rule,
            "{result}"
        );
        project.assert_no_destination();
    }
}

#[test]
fn second_pass_rechecks_the_listener_and_destination() {
    for listener in [true, false] {
        let project = Project::new();
        let mut import = project.launch(NAMED, true, true, None);
        import.question();
        let root = project.root.path();
        let _bound = listener.then(|| UnixListener::bind(root.join("socket")).unwrap());
        if !listener {
            symlink(root.join("source"), root.join("data")).unwrap();
        }
        import.answer(ANSWER);
        let result = import.finish(2, true);
        let detail = result["detail"].as_str().unwrap();
        if listener {
            assert!(detail.contains("listening"), "{result}");
        } else {
            // The destination's deepest existing component is a symlink.
            // The facade refuses it before resolving where it points.
            assert_eq!(detail, "cannot resolve destination before writing");
            assert_eq!(fs::read_dir(root.join("source")).unwrap().count(), 1);
        }
        assert!(!root.join("source/.orch-project").exists());
    }
}

#[test]
fn typed_consent_refuses_a_retargeted_alias_or_replaced_source_directory() {
    for alias in [true, false] {
        let project = Project::new();
        let other = Project::new();
        let source = project.root.path().join("source");
        let original = project.root.path().join("original");
        let replacement = other.root.path().join("source");
        if alias {
            fs::rename(&source, &original).unwrap();
            symlink(&original, &source).unwrap();
        }
        let mut import = project.launch(NAMED, true, true, None);
        import.question();
        if alias {
            fs::remove_file(&source).unwrap();
            symlink(replacement, &source).unwrap();
        } else {
            fs::rename(&source, &original).unwrap();
            fs::rename(replacement, &source).unwrap();
        }
        import.answer(ANSWER);
        let result = import.finish(2, true);
        assert_eq!(
            result["detail"],
            "source project changed while awaiting confirmation"
        );
        assert_eq!(result["imported"], 0);
        project.assert_no_destination();
        other.assert_no_destination();
        assert!(!original.join(".orch-project").exists());
    }
}

#[test]
fn unfinished_resume_asks_again_after_releasing_the_retained_lock() {
    use orch_infra::data_dir::{DataDir, Holder, LockKind, paths::default_name};
    use orch_infra::sqlite::{
        ConnectionRole, SqliteStorage, StorageOptions, Synchronous, open_connection,
    };
    use std::os::unix::fs::PermissionsExt;
    use std::sync::Arc;

    let project = Project::new();
    let root = project.root.path();
    let home = root.join("data");
    fs::create_dir(&home).unwrap();
    fs::set_permissions(&home, fs::Permissions::from_mode(0o700)).unwrap();
    let destination = home.join(default_name(&root.join("source")).unwrap());
    let lock = || {
        DataDir::acquire(
            &destination,
            &Holder {
                kind: LockKind::Import,
                pid: std::process::id(),
                started_at: TIME.into(),
                binary_version: "test".into(),
                executable: "synthetic import fixture".into(),
            },
        )
        .unwrap()
    };
    tokio::runtime::Runtime::new().unwrap().block_on(async {
        SqliteStorage::open(Arc::new(lock()), StorageOptions::default())
            .unwrap()
            .close()
            .await
            .unwrap();
    });
    {
        let data = lock();
        open_connection(&data, ConnectionRole::Writer, Synchronous::Normal)
            .unwrap()
            .execute_batch(
                "CREATE TRIGGER stop_import BEFORE INSERT ON import_manifest
                 WHEN NEW.entity='legacy_file_v1'
                 BEGIN SELECT RAISE(ABORT,'synthetic completion interruption'); END;",
            )
            .unwrap();
    }
    let stopped = project
        .launch(
            &["--assume-stopped", "run_named", "--resume", "--yes"],
            true,
            true,
            None,
        )
        .finish(1, false);
    assert_eq!(stopped["unfinished"], true);
    {
        let data = lock();
        open_connection(&data, ConnectionRole::Writer, Synchronous::Normal)
            .unwrap()
            .execute_batch("DROP TRIGGER stop_import")
            .unwrap();
    }
    let mut import = project.launch(
        &["--assume-stopped", "run_named", "--resume"],
        true,
        true,
        None,
    );
    import.question();
    {
        let _guard = Flock::lock(
            File::open(destination.join("orch.lock")).unwrap(),
            FlockArg::LockExclusiveNonblock,
        )
        .expect("the first pass released the retained destination lock");
    }
    import.answer(ANSWER);
    assert_eq!(import.finish(0, true)["unfinished"], false);
}
