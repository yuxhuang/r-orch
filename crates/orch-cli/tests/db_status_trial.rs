//! The status-only trial, joined: the real `orch import`, the real
//! `orch-db-trial` server and the real `orch db status`, over invented projects
//! in a private temporary directory.
//!
//! The server is another package's binary, so Cargo does not name it here. A
//! run of the workspace builds it; a run of this target alone needs
//! `cargo build -p orch-daemon --bin orch-db-trial` first.
#![cfg(target_os = "linux")]

use std::collections::BTreeMap;
use std::io::{BufRead, BufReader, Read, Write};
use std::os::unix::fs::{DirBuilderExt, MetadataExt, PermissionsExt};
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus, Output, Stdio};
use std::sync::mpsc;
use std::time::{Duration, Instant};
use std::{fs, thread};

use nix::sys::signal::{Signal, kill};
use nix::unistd::Pid;
use orch_client::{ClientConfig, ClientError};
use orch_proto::handshake::{Caller, CallerKind, Intent, SessionMode};
use orch_proto::path::WirePath;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

const WAIT: Duration = Duration::from_secs(60);
const SOCKET: &str = "./private/status.sock";
const MISSING: &str = "Not reported: database path, sizes, generation, free space and floor, \
     other row counts, maintenance runs, import record, legacy changes";

/// Every child starts from an empty environment inside the temporary directory.
fn command(root: &Path, program: &Path) -> Command {
    let mut command = Command::new(program);
    command
        .env_clear()
        .env("HOME", root.join("home"))
        .env("TMPDIR", root.join("tmp"))
        .env("XDG_CONFIG_HOME", root.join("xdg"))
        .env("XDG_CACHE_HOME", root.join("xdg"))
        .env("XDG_RUNTIME_DIR", root.join("run"))
        .env("ORCHESTRY_GLOBAL_CONFIG_PATH", root.join("global.yml"))
        .current_dir(root);
    command
}

fn orch() -> &'static Path {
    Path::new(env!("CARGO_BIN_EXE_orch"))
}

fn trial_binary() -> PathBuf {
    let path = orch().with_file_name("orch-db-trial");
    assert!(
        path.is_file(),
        "orch-db-trial is not built: run `cargo build -p orch-daemon --bin orch-db-trial`"
    );
    path
}

fn private_dir(path: &Path) {
    fs::DirBuilder::new().mode(0o700).create(path).unwrap();
    // Whatever the umask of the run was.
    fs::set_permissions(path, fs::Permissions::from_mode(0o700)).unwrap();
}

/// An invented project with one file for each of `tasks`, and one template.
fn project(root: &Path, name: &str, tasks: &[&str]) {
    private_dir(&root.join(name));
    let state = root.join(name).join(".orchestry");
    private_dir(&state);
    private_dir(&state.join("templates"));
    fs::write(state.join("templates/note.md"), "invented template\n").unwrap();
    if tasks.is_empty() {
        return;
    }
    private_dir(&state.join("tasks"));
    for task in tasks {
        fs::write(
            state.join(format!("tasks/{task}.yml")),
            format!(
                "id: {task}\ntitle: invented\ndescription: invented\nstatus: todo\n\
                 priority: 1\ncreated_at: '2025-01-01T00:00:00.000Z'\n\
                 updated_at: '2025-01-01T00:00:00.000Z'\nattempts: 0\nmax_attempts: 3\n"
            ),
        )
        .unwrap();
    }
}

/// `orch import` as the trial's preparation runs it: into the default data home
/// under `HOME`, unless `places` names other ones.
fn import(root: &Path, name: &str, places: &[(&str, &str)]) {
    let mut import = command(root, orch());
    import
        .env("ORCH_SOCKET", root.join("no-daemon"))
        .args(["--json", "import", "--from"])
        .arg(root.join(name));
    for (variable, directory) in places {
        import.env(variable, root.join(directory));
    }
    let output = bounded_output(import);
    assert!(output.status.success(), "{output:?}");
}

fn imported_directory(root: &Path, name: &str) -> PathBuf {
    root.join("home/.orchestry/daemons")
        .join(orch_infra::data_dir::paths::default_name(&root.join(name)).unwrap())
}

/// A copy with its own inodes and the same modes.
fn copy(from: &Path, to: &Path) {
    fs::create_dir(to).unwrap();
    for entry in fs::read_dir(from).unwrap() {
        let entry = entry.unwrap();
        let target = to.join(entry.file_name());
        if entry.file_type().unwrap().is_dir() {
            copy(&entry.path(), &target);
        } else {
            fs::copy(entry.path(), &target).unwrap();
        }
    }
    fs::set_permissions(to, fs::metadata(from).unwrap().permissions()).unwrap();
}

/// Every entry below `root`: its mode and, for a file, the hash of its bytes.
fn inventory(root: &Path) -> BTreeMap<PathBuf, (u32, Option<String>)> {
    let mut found = BTreeMap::new();
    let mut open = vec![root.to_path_buf()];
    while let Some(directory) = open.pop() {
        for entry in fs::read_dir(&directory).unwrap() {
            let path = entry.unwrap().path();
            let metadata = path.symlink_metadata().unwrap();
            let hash = if metadata.is_dir() {
                open.push(path.clone());
                None
            } else {
                Some(format!("{:x}", Sha256::digest(fs::read(&path).unwrap())))
            };
            found.insert(
                path.strip_prefix(root).unwrap().to_path_buf(),
                (metadata.mode(), hash),
            );
        }
    }
    found
}

/// The exit of a child. One that outlives the bound is killed and reaped.
fn wait(child: &mut Child) -> ExitStatus {
    let deadline = Instant::now() + WAIT;
    loop {
        if let Some(status) = child.try_wait().unwrap() {
            return status;
        }
        if Instant::now() >= deadline {
            let _ = child.kill();
            let _ = child.wait();
            panic!("a child did not exit in time");
        }
        thread::sleep(Duration::from_millis(10));
    }
}

/// Run a child to its end under the bound of [`wait`], with what it wrote.
fn bounded_output(mut command: Command) -> Output {
    fn drain(mut pipe: impl Read + Send + 'static) -> mpsc::Receiver<Vec<u8>> {
        let (send, bytes) = mpsc::channel();
        thread::spawn(move || {
            let mut read = Vec::new();
            pipe.read_to_end(&mut read).unwrap();
            let _ = send.send(read);
        });
        bytes
    }
    let mut child = command
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    // Read while the child runs, so that a full pipe cannot hold it.
    let stdout = drain(child.stdout.take().unwrap());
    let stderr = drain(child.stderr.take().unwrap());
    Output {
        status: wait(&mut child),
        stdout: stdout.recv_timeout(WAIT).expect("the child's output ends"),
        stderr: stderr.recv_timeout(WAIT).expect("the child's errors end"),
    }
}

/// A trial server in the owner's form: relative paths, run from the workspace.
fn trial(root: &Path, project: &str, data: &str, sync: Option<&str>) -> Command {
    let mut server = command(root, &trial_binary());
    server.args(["--project", project, "--data-dir", data, "--socket", SOCKET]);
    if let Some(sync) = sync {
        server.args(["--sync", sync]);
    }
    server.stdin(Stdio::null()).stderr(Stdio::piped());
    server
}

struct Server {
    child: Child,
    lines: mpsc::Receiver<String>,
}

impl Server {
    fn start(root: &Path, project: &str, data: &str, sync: Option<&str>) -> Self {
        let mut child = trial(root, project, data, sync).spawn().unwrap();
        let errors = child.stderr.take().unwrap();
        let (send, lines) = mpsc::channel();
        thread::spawn(move || {
            for line in BufReader::new(errors).lines().map_while(Result::ok) {
                if send.send(line).is_err() {
                    break;
                }
            }
        });
        let server = Self { child, lines };
        assert_eq!(
            server.line(),
            format!(
                "orch-db-trial: listening; writer sync mode {}",
                sync.unwrap_or("normal")
            )
        );
        server
    }

    fn line(&self) -> String {
        self.lines
            .recv_timeout(WAIT)
            .expect("a line from the trial server")
    }

    /// The next connection ended as `ended`, and since the start the factory
    /// and the status read ran `reads` times each.
    #[track_caller]
    fn ended(&self, ended: &str, reads: u64) {
        assert_eq!(
            self.line(),
            format!("orch-db-trial: {ended}; factory calls {reads}, status reads {reads}")
        );
    }

    fn signal(&self, signal: Signal) {
        kill(Pid::from_raw(self.child.id().try_into().unwrap()), signal).unwrap();
    }

    /// The process is reaped with exit 0, its socket is gone and the copy's
    /// lock is free.
    fn stopped(mut self, root: &Path, data: &str) {
        assert_eq!(self.line(), "orch-db-trial: stopped");
        assert_eq!(wait(&mut self.child).code(), Some(0));
        assert!(!root.join(SOCKET).exists(), "the socket was left behind");
        lock_is_free(root, data);
    }

    /// The server says why its stop failed, is reaped with exit 1 and the
    /// copy's lock is free. It never says that it stopped.
    fn failed_to_stop(mut self, root: &Path, data: &str, reason: &str) {
        let line = self.line();
        assert!(line.contains(reason), "{reason:?} not in {line}");
        assert_eq!(wait(&mut self.child).code(), Some(1));
        lock_is_free(root, data);
    }
}

fn lock_is_free(root: &Path, data: &str) {
    let lock = fs::File::open(root.join(data).join("orch.lock")).unwrap();
    lock.try_lock().expect("the data directory's lock is free");
}

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn status(root: &Path, project: &str) -> Command {
    let mut status = command(root, orch());
    status.args(["--project", project, "db", "status", "--socket", SOCKET]);
    status
}

fn run(command: Command) -> (Option<i32>, String, String) {
    let Output {
        status,
        stdout,
        stderr,
    } = bounded_output(command);
    (
        status.code(),
        String::from_utf8(stdout).unwrap(),
        String::from_utf8(stderr).unwrap(),
    )
}

/// The report of the real command line, in both of its forms.
fn report(root: &Path, project: &str, server: &Server, reads: u64) -> (String, Value) {
    let (code, text, errors) = run(status(root, project));
    assert_eq!(code, Some(0), "{errors}");
    server.ended("answered", reads);
    let mut as_json = status(root, project);
    as_json.arg("--json");
    let (code, value, errors) = run(as_json);
    assert_eq!(code, Some(0), "{errors}");
    server.ended("answered", reads + 1);
    (text, serde_json::from_str(&value).unwrap())
}

fn check_report(text: &str, value: &Value, tasks: u64, sync: &str) {
    assert_eq!(value["completeness"], "incomplete", "{value}");
    assert_eq!(value["tasks"], tasks, "{value}");
    assert_eq!(
        value["schema_version"],
        orch_infra::sqlite::migrations::SCHEMA_VERSION,
        "{value}"
    );
    assert_eq!(value["journal_mode"], "wal", "{value}");
    assert_eq!(value["writer_sync"], sync, "{value}");
    assert_eq!(value["missing"].as_array().unwrap().len(), 8, "{value}");
    // Present, and `null` rather than zero where nothing reported a value.
    assert!(value.as_object().unwrap().contains_key("oldest_read_ms"));
    assert_eq!(value["oldest_read_ms"], Value::Null, "{value}");
    let backlog = value["wal_backlog_bytes"]
        .as_u64()
        .map_or_else(|| "unknown".to_owned(), |bytes| format!("{bytes} bytes"));
    assert_eq!(
        text,
        format!(
            "Incomplete: this report does not hold every database fact.\n\
             Tasks: {tasks}\n\
             Schema version: {}\n\
             Journal mode: wal\n\
             Writer sync mode: {sync}\n\
             WAL backlog: {backlog}\n\
             Oldest read: unknown\n\
             {MISSING}\n",
            orch_infra::sqlite::migrations::SCHEMA_VERSION
        )
    );
}

/// The real client library, declaring a frontend the command line never does.
fn declared(root: &Path, kind: CallerKind) -> ClientError {
    let config = ClientConfig {
        cwd: root.to_path_buf(),
        project_root: Some(root.join("project")),
        socket: Some(root.join("private/status.sock")),
        test_socket_root: None,
        caller: Caller {
            kind,
            agent_id: None,
            pid: None,
        },
        mode: SessionMode::Normal,
        agent_context: false,
    };
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(orch_client::protocol3::db_status::invoke(&config))
        .expect_err("refused")
}

/// A hand-written peer, for what no real client sends.
struct Raw {
    stream: BufReader<UnixStream>,
}

impl Raw {
    fn connect(root: &Path) -> Self {
        let stream = UnixStream::connect(root.join(SOCKET)).unwrap();
        stream.set_read_timeout(Some(WAIT)).unwrap();
        stream.set_write_timeout(Some(WAIT)).unwrap();
        Self {
            stream: BufReader::new(stream),
        }
    }

    /// Sends a command line's hello and returns the server's answer.
    fn hello(&mut self, root: &Path, binary: &str, intent: Intent) -> Value {
        let project = root.join("project").canonicalize().unwrap();
        let state = fs::metadata(project.join(".orchestry")).unwrap();
        self.send(&format!(
            "{}\n",
            json!({"hello": {
                "protocol": orch_proto::v3::PROTOCOL,
                "binary": binary,
                "project_root": WirePath::new(&project).unwrap(),
                "project_id": {"dev": state.dev(), "ino": state.ino()},
                "intent": intent,
                "caller": {"kind": CallerKind::Cli, "agent_id": null, "pid": null},
            }})
        ));
        serde_json::from_str(&self.receive()).unwrap()
    }

    /// A welcomed session of this build.
    fn session(root: &Path) -> Self {
        let mut raw = Self::connect(root);
        let reply = raw.hello(root, orch_proto::BINARY_VERSION, Intent::Session);
        assert_eq!(reply["welcome"]["compatible"], true, "{reply}");
        raw
    }

    fn send(&mut self, text: &str) {
        // The server may close before an oversized line is all written.
        let _ = self.stream.get_mut().write_all(text.as_bytes());
    }

    /// The next line, or nothing when the server closed.
    fn receive(&mut self) -> String {
        let mut line = String::new();
        if let Err(error) = self.stream.read_line(&mut line) {
            assert_eq!(error.kind(), std::io::ErrorKind::ConnectionReset, "{error}");
        }
        line
    }

    fn closed_without_a_reply(mut self) {
        let mut rest = Vec::new();
        if let Err(error) = self.stream.read_to_end(&mut rest) {
            assert_eq!(error.kind(), std::io::ErrorKind::ConnectionReset, "{error}");
        }
        assert!(rest.is_empty(), "{}", String::from_utf8_lossy(&rest));
    }
}

const REQUEST: &str = "{\"id\":1,\"req\":{\"op\":\"db.status\",\"args\":{}}}\n";

/// A start that must end without listening, with `code` and `reason`.
#[track_caller]
fn refused_start(start: Command, root: &Path, code: i32, reason: &str) -> String {
    let Output { status, stderr, .. } = bounded_output(start);
    let errors = String::from_utf8(stderr).unwrap();
    assert_eq!(status.code(), Some(code), "{errors}");
    assert!(errors.contains(reason), "{reason:?} not in {errors}");
    assert!(!errors.contains("listening"), "{errors}");
    assert!(
        !errors.contains(root.to_str().unwrap()),
        "a refusal names a path: {errors}"
    );
    errors
}

/// Stop with a connection admitted and its request not yet sent: the server
/// answers it first. No signal here arrives during a running read.
fn stop_with_an_open_connection(root: &Path, server: &Server, signal: Signal, reads: u64) {
    let mut last = Raw::session(root);
    server.signal(signal);
    last.send(REQUEST);
    let reply: Value = serde_json::from_str(&last.receive()).unwrap();
    assert_eq!(reply["ok"]["tasks"], 2, "{reply}");
    server.ended("answered", reads);
}

/// A copy as a refused start must leave it: every entry, but for the index and
/// log that SQLite may keep while it reads the completion record.
fn kept(data: &Path) -> BTreeMap<PathBuf, (u32, Option<String>)> {
    let mut found = inventory(data);
    found.remove(Path::new("orch.db-wal"));
    found.remove(Path::new("orch.db-shm"));
    found
}

/// [`kept`] of a copy with one part of its layout taken out, so that a start
/// which lays the directory out shows, as one that writes its holder record does.
fn before_refusal(data: &Path) -> BTreeMap<PathBuf, (u32, Option<String>)> {
    fs::remove_dir(data.join("repos")).unwrap();
    kept(data)
}

/// Run SQL on a data directory that no process holds.
fn alter(data: &Path, sql: &str) {
    use orch_infra::data_dir::{DataDir, Holder, LockKind};
    use orch_infra::sqlite::{ConnectionRole, Synchronous, open_connection};
    let data = DataDir::acquire(
        data,
        &Holder {
            kind: LockKind::Import,
            pid: std::process::id(),
            started_at: "invented".into(),
            binary_version: "test".into(),
            executable: "db_status_trial fixture".into(),
        },
    )
    .unwrap();
    open_connection(&data, ConnectionRole::Writer, Synchronous::Normal)
        .unwrap()
        .execute_batch(sql)
        .unwrap();
}

#[test]
fn the_trial_server_and_command_line_report_a_copy_and_leave_the_original_unchanged() {
    let workspace = tempfile::tempdir().unwrap();
    let root = workspace.path();
    for directory in ["home", "tmp", "xdg", "run", "private"] {
        private_dir(&root.join(directory));
    }
    project(root, "project", &["alpha", "beta"]);
    project(root, "empty", &[]);
    project(root, "unknown", &[]);
    import(root, "project", &[]);
    import(root, "empty", &[("ORCH_DATA_DIR", "elsewhere")]);
    // Recorded in a data home that the trial's starts do not read.
    import(
        root,
        "unknown",
        &[
            ("ORCH_DATA_HOME", "other-home"),
            ("ORCH_DATA_DIR", "unrecorded"),
        ],
    );
    let original = imported_directory(root, "project");
    let prepared = inventory(&original);
    let prepared_empty = inventory(&root.join("elsewhere"));
    copy(&original, &root.join("copy"));
    copy(&root.join("elsewhere"), &root.join("empty-copy"));
    assert_ne!(
        fs::metadata(original.join("orch.db")).unwrap().ino(),
        fs::metadata(root.join("copy/orch.db")).unwrap().ino(),
    );

    startup_refusals(root, &original);
    assert_eq!(
        inventory(&original),
        prepared,
        "a refused start changed the original"
    );

    // Writer sync mode normal, in the owner's two commands.
    let server = Server::start(root, "./project", "./copy", None);
    let socket = root.join(SOCKET).symlink_metadata().unwrap();
    assert_eq!(socket.mode() & 0o777, 0o600);
    let (text, value) = report(root, "./project", &server, 1);
    check_report(&text, &value, 2, "normal");
    session_refusals(root, &server);

    // A second start is refused and names the holder.
    let held = refused_start(
        trial(root, "./project", "./copy", None),
        root,
        4,
        "data directory held by",
    );
    assert!(held.contains("orch-db-trial"), "{held}");
    assert!(held.contains(&server.child.id().to_string()), "{held}");
    assert!(root.join(SOCKET).exists());
    let (_, value) = report(root, "./project", &server, 5);
    assert_eq!(value["tasks"], 2);

    // Ctrl-C while a connection is open.
    stop_with_an_open_connection(root, &server, Signal::SIGINT, 7);
    server.stopped(root, "copy");
    assert_eq!(inventory(&original), prepared, "the original changed");

    // Writer sync mode full. Each start takes a fresh copy: opening one may
    // fold its log into its database.
    copy(&original, &root.join("copy-full"));
    let server = Server::start(root, "./project", "./copy-full", Some("full"));
    let (text, value) = report(root, "./project", &server, 1);
    check_report(&text, &value, 2, "full");
    stop_with_an_open_connection(root, &server, Signal::SIGTERM, 3);
    server.stopped(root, "copy-full");

    // No task is zero, and stays apart from what nothing reported.
    let server = Server::start(root, "./empty", "./empty-copy", None);
    let (text, value) = report(root, "./empty", &server, 1);
    check_report(&text, &value, 0, "normal");
    // With no connection open.
    server.signal(Signal::SIGTERM);
    server.stopped(root, "empty-copy");
    assert_eq!(
        inventory(&root.join("elsewhere")),
        prepared_empty,
        "the empty project's original changed"
    );

    // A socket path that no longer holds the server's socket is left as it is,
    // and the stop fails.
    copy(&original, &root.join("copy-kept"));
    let server = Server::start(root, "./project", "./copy-kept", None);
    fs::rename(root.join(SOCKET), root.join("private/moved.sock")).unwrap();
    fs::write(root.join(SOCKET), "another file").unwrap();
    server.signal(Signal::SIGINT);
    server.failed_to_stop(root, "copy-kept", "cannot be confirmed at its path");
    assert_eq!(fs::read(root.join(SOCKET)).unwrap(), b"another file");
    assert!(root.join("private/moved.sock").symlink_metadata().is_ok());

    assert_eq!(inventory(&original), prepared, "the original changed");
}

/// Each refused peer is given no status, and neither the factory nor the read
/// runs for it: the count stays at the two reads made before.
fn session_refusals(root: &Path, server: &Server) {
    let mut agent = status(root, "./project");
    agent.env("ORCH_AGENT_ID", "agt_invented");
    let (code, out, errors) = run(agent);
    assert_ne!(code, Some(0), "{out}");
    assert!(out.is_empty(), "{out}");
    assert!(errors.contains("local command line only"), "{errors}");
    server.ended("refused: not permitted or unreadable", 2);

    // Refused by the command line itself: no connection is made.
    let mut named = command(root, orch());
    named.args([
        "--agent",
        "agt_invented",
        "--project",
        "./project",
        "db",
        "status",
        "--socket",
        SOCKET,
    ]);
    let (code, out, errors) = run(named);
    assert_eq!(code, Some(2), "{errors}");
    assert!(out.is_empty(), "{out}");
    let mut elsewhere = command(root, orch());
    elsewhere
        .current_dir(root.join("project"))
        .args(["--project", ".", "status"]);
    let (code, _, errors) = run(elsewhere);
    assert_eq!(code, Some(2), "{errors}");

    for kind in [CallerKind::Tui, CallerKind::Web, CallerKind::Mcp] {
        let refused = declared(root, kind);
        assert!(
            refused.to_string().contains("local command line only"),
            "{kind:?}: {refused}"
        );
        server.ended("refused: not permitted or unreadable", 2);
    }

    // Another project's client.
    let (code, out, errors) = run(status(root, "./empty"));
    assert_ne!(code, Some(0), "{out}");
    assert!(out.is_empty(), "{out}");
    assert!(!errors.is_empty());
    server.ended("refused: project", 2);

    // An installed client speaks protocol 2.
    let mut installed = command(root, orch());
    installed
        .current_dir(root.join("project"))
        .env("ORCH_SOCKET", root.join(SOCKET))
        .args(["task", "list"]);
    let (code, out, errors) = run(installed);
    assert_ne!(code, Some(0), "{out}{errors}");
    server.ended("refused: version", 2);

    // The same protocol from another build.
    let reply = Raw::connect(root).hello(root, "0.0.0-invented", Intent::Session);
    assert_eq!(reply["welcome"]["compatible"], false, "{reply}");
    server.ended("refused: version", 2);

    // A stop intent does not stop the server.
    let reply = Raw::connect(root).hello(root, orch_proto::BINARY_VERSION, Intent::Stop);
    assert_eq!(reply["reject"]["code"], "stop_failed", "{reply}");
    server.ended("refused: intent", 2);

    // Another operation, a malformed line, an oversized one and none at all.
    for (request, ended) in [
        (
            "{\"id\":1,\"req\":{\"op\":\"task.list\",\"args\":{}}}\n".to_owned(),
            "refused: request",
        ),
        ("{\n".to_owned(), "refused: request"),
        (
            format!("{}\n", "a".repeat(orch_proto::frame::MAX_FRAME_BYTES + 1)),
            "closed: no request",
        ),
    ] {
        let mut raw = Raw::session(root);
        raw.send(&request);
        raw.closed_without_a_reply();
        server.ended(ended, 2);
    }
    drop(Raw::session(root));
    server.ended("closed: no request", 2);

    // A client that leaves during its read: the server goes on.
    let mut leaver = Raw::session(root);
    leaver.send(REQUEST);
    drop(leaver);
    let ended = server.line();
    assert!(
        ended.ends_with("; factory calls 3, status reads 3"),
        "{ended}"
    );

    let (code, _, errors) = run(status(root, "./project"));
    assert_eq!(code, Some(0), "{errors}");
    server.ended("answered", 4);
}

/// Every start that is not of a fresh copy of a completed import's recorded
/// original ends before listening, and writes no backup and runs no migration.
fn startup_refusals(root: &Path, original: &Path) {
    let start = |project: &str, data: &str| trial(root, project, data, None);

    refused_start(
        start("./project", "./absent"),
        root,
        2,
        "no database and lock",
    );
    assert!(!root.join("absent").exists(), "a directory was created");

    // The import's own directory, under its default name and under a name of
    // the operator's choosing: the record names both.
    let written = original.strip_prefix(root).unwrap().to_str().unwrap();
    refused_start(start("./project", written), root, 2, "name a copy of it");
    let elsewhere = inventory(&root.join("elsewhere"));
    refused_start(
        start("./empty", "./elsewhere"),
        root,
        2,
        "name a copy of it",
    );
    // Named for a project whose record names another directory.
    refused_start(
        start("./project", "./elsewhere"),
        root,
        2,
        "name a fresh copy of it",
    );
    assert_eq!(
        inventory(&root.join("elsewhere")),
        elsewhere,
        "the original changed"
    );

    // Where no record names the original, neither it nor a copy of it is opened.
    let unrecorded = inventory(&root.join("unrecorded"));
    copy(&root.join("unrecorded"), &root.join("unknown-copy"));
    for data in ["./unrecorded", "./unknown-copy"] {
        refused_start(start("./unknown", data), root, 2, "start with the HOME");
    }
    assert_eq!(
        inventory(&root.join("unrecorded")),
        unrecorded,
        "the original changed"
    );
    assert_eq!(inventory(&root.join("unknown-copy")), unrecorded);

    // A hard link would write into the original.
    copy(original, &root.join("linked"));
    fs::remove_file(root.join("linked/orch.db")).unwrap();
    fs::hard_link(original.join("orch.db"), root.join("linked/orch.db")).unwrap();
    refused_start(start("./project", "./linked"), root, 2, "make a real copy");
    fs::remove_file(root.join("linked/orch.db")).unwrap();

    // Another project's copy, and the same path holding another directory.
    refused_start(
        start("./empty", "./copy"),
        root,
        2,
        "name a fresh copy of it",
    );
    // This one passes as a copy and is locked, so it is a copy of its own.
    copy(original, &root.join("moved-copy"));
    let untouched = before_refusal(&root.join("moved-copy"));
    fs::rename(root.join("project"), root.join("moved")).unwrap();
    copy(&root.join("moved"), &root.join("project"));
    refused_start(
        start("./project", "./moved-copy"),
        root,
        2,
        "not the one the import read",
    );
    assert_eq!(kept(&root.join("moved-copy")), untouched);
    fs::remove_dir_all(root.join("project")).unwrap();
    fs::rename(root.join("moved"), root.join("project")).unwrap();

    // Each case is an import of its own, altered and then copied, so that the
    // copy is one of the recorded original.
    let completed = "no completed import of this project";
    let schema = "not of the schema this build ships";
    let current = orch_infra::sqlite::migrations::SCHEMA_VERSION;
    for (name, sql, reason) in [
        (
            "incomplete",
            "DELETE FROM daemon_config WHERE key LIKE 'import-complete:%'".to_owned(),
            completed,
        ),
        (
            "older",
            format!("PRAGMA user_version = {}", current - 1),
            schema,
        ),
        (
            "newer",
            format!("PRAGMA user_version = {}", current + 1),
            schema,
        ),
    ] {
        project(root, name, &[]);
        import(root, name, &[]);
        let own = imported_directory(root, name);
        alter(&own, &sql);
        let altered = inventory(&own);
        let data = format!("{name}-copy");
        copy(&own, &root.join(&data));
        let untouched = before_refusal(&root.join(&data));
        refused_start(
            start(&format!("./{name}"), &format!("./{data}")),
            root,
            2,
            reason,
        );
        assert_eq!(
            kept(&root.join(&data)),
            untouched,
            "{name}: the copy was written"
        );
        assert_eq!(inventory(&own), altered, "{name}: the original changed");
    }

    // The socket needs a private directory and a free name.
    let untouched = before_refusal(&root.join("copy"));
    private_dir(&root.join("open"));
    fs::set_permissions(root.join("open"), fs::Permissions::from_mode(0o755)).unwrap();
    let mut shared = command(root, &trial_binary());
    shared.args([
        "--project",
        "./project",
        "--data-dir",
        "./copy",
        "--socket",
        "./open/status.sock",
    ]);
    refused_start(shared, root, 2, "mode 0700");
    fs::write(root.join(SOCKET), "not a socket").unwrap();
    refused_start(start("./project", "./copy"), root, 2, "already exists");
    assert_eq!(fs::read(root.join(SOCKET)).unwrap(), b"not a socket");
    fs::remove_file(root.join(SOCKET)).unwrap();
    assert_eq!(kept(&root.join("copy")), untouched);
}
