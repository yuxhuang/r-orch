//! Drivers for every frontend kind (T2a): CLI, TUI (real `orch tui` in a
//! private tmux), `orch web`, and `orch mcp` over stdio, all against a
//! [`Scene`] that fixes what the daemon looks like (absent, stale socket, or a
//! handshake peer of a different protocol version).
//!
//! Hermeticity is inherited from [`orch_command`]: cleared environment,
//! private `HOME` and global config, a short socket path under a 0700 `/tmp`
//! dir. Nothing here touches a real project, a real daemon or a real AI CLI.
//! Every spawned child is in its own process group and is killed by `Drop`.
#![allow(dead_code, reason = "each daemon_* test crate uses a subset")]

use super::*;
use orch_proto::bounded::{BoundedString, Id};
use orch_proto::discovery::{DISCOVERY_SCHEMA, DaemonRecord};
use orch_proto::handshake::{
    HANDSHAKE_TIMEOUT, HandshakeReply, HelloFrame, MAX_HANDSHAKE_BYTES, Welcome,
};
use orch_proto::ndjson::{FrameReader, write_frame};
use orch_proto::path::WirePath;
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::io::{BufRead, BufReader, Write};
use std::os::unix::fs::{MetadataExt, OpenOptionsExt};
use std::os::unix::net::UnixListener;
use std::process::{Child, Command, Stdio};
use std::sync::mpsc::{self, Receiver};
use std::time::{Duration, Instant};

/// What the project's daemon looks like to the client under test.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Cond {
    /// Nothing at the socket path.
    NoSocket,
    /// A socket inode a crashed owner left behind: connecting is refused.
    StaleSocket,
    /// A handshake-only peer whose protocol is one ahead of this binary's.
    Skew,
}

pub const NATIVE_PROTOCOL: u32 = orch_proto::v3::PROTOCOL;
pub const SKEW_PROTOCOL: u32 = NATIVE_PROTOCOL + 1;

/// Bind a private listener for the pointed project without inheriting the
/// test runner's data home or adapter environment.
pub fn pointed_harness(root: &Path, home: &Path) -> orch_daemon::testing::HarnessBuilder {
    switch_fixture::require_hosted_ci();
    orch_daemon::testing::DaemonHarness::builder()
        .environment([
            ("HOME".into(), home.as_os_str().to_owned()),
            (
                "ORCH_DATA_HOME".into(),
                switch_fixture::data_home(root).into_os_string(),
            ),
        ])
        .global_config_path(home.join("global.yml"))
        .on_socket()
}

/// A private socket that speaks only the frozen hello/welcome exchange.
struct SkewPeer {
    // Dropping this runtime cancels the accept loop before the sandbox drops.
    _runtime: tokio::runtime::Runtime,
}

impl SkewPeer {
    fn bind(root: &Path, socket: &Path, executable: &Path) -> Self {
        let project = orch_client::Project::discover(root, Some(root)).expect("fixture project");
        let welcome = Welcome {
            protocol: SKEW_PROTOCOL,
            binary: BoundedString::new(orch_proto::BINARY_VERSION).expect("fixture version"),
            project_root: WirePath::new(root).expect("fixture project path"),
            project_id: project.id,
            instance: Id::new("skew-fixture").expect("fixture instance"),
            pid: std::process::id(),
            compatible: false,
            stop_state: None,
        };
        let record = DaemonRecord {
            schema: DISCOVERY_SCHEMA,
            project_root: welcome.project_root.clone(),
            project_id: welcome.project_id,
            socket: WirePath::new(socket).expect("fixture socket path"),
            pid: welcome.pid,
            binary: welcome.binary.clone(),
            protocol: welcome.protocol,
            executable: WirePath::new(executable).expect("fixture binary path"),
            started_at: Id::new("2026-01-01T00:00:00Z").expect("fixture start time"),
            instance: welcome.instance.clone(),
        };
        let record_path = native::endpoint_record(root);
        native::private_dir(record_path.parent().expect("fixture record parent"));
        let record_file = fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(record_path)
            .expect("create fixture endpoint record");
        serde_json::to_writer(record_file, &record).expect("write fixture endpoint record");

        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .expect("handshake peer runtime");
        let listener = {
            let _entered = runtime.enter();
            tokio::net::UnixListener::bind(socket).expect("bind the private skew socket")
        };
        let reply = HandshakeReply::welcome(welcome);
        runtime.spawn(async move {
            loop {
                let (mut stream, _) = listener.accept().await.expect("accept fixture connection");
                let mut reader = FrameReader::new(tokio::io::BufReader::new(&mut stream));
                let hello = tokio::time::timeout(
                    HANDSHAKE_TIMEOUT,
                    reader.read::<HelloFrame>(MAX_HANDSHAKE_BYTES),
                )
                .await;
                // A connect-only probe can close without sending a hello.
                if let Ok(Ok(Some(hello))) = hello {
                    assert_eq!(hello.hello.project_id, project.id);
                    let _ = write_frame(&mut stream, &reply, MAX_HANDSHAKE_BYTES).await;
                }
                // Closing after the welcome matches the daemon's skew path.
            }
        });
        Self { _runtime: runtime }
    }
}

/// One isolated project + endpoint in a given [`Cond`].
pub struct Scene {
    pub root: PathBuf,
    pub socket: PathBuf,
    pub test_root: PathBuf,
    pub cond: Cond,
    _skew: Option<SkewPeer>,
    sandbox: Sandbox,
}

impl Scene {
    pub fn new(cond: Cond) -> Scene {
        let sandbox = Sandbox::new().with_own_binary();
        sandbox.init_project();
        let root = sandbox.root();
        let socket = sandbox.socket();
        let skew = match cond {
            Cond::NoSocket => None,
            Cond::StaleSocket => {
                drop(UnixListener::bind(&socket).expect("bind stale fixture socket"));
                assert!(socket.exists());
                None
            }
            Cond::Skew => Some(SkewPeer::bind(&root, &socket, sandbox.own().exe())),
        };
        Scene {
            root,
            socket,
            test_root: sandbox.short_dir().to_path_buf(),
            cond,
            _skew: skew,
            sandbox,
        }
    }

    pub fn sandbox(&self) -> &Sandbox {
        assert_ne!(self.cond, Cond::Skew, "a skew scene cannot start a daemon");
        &self.sandbox
    }

    /// The names and folders that make a process this scene's.
    pub fn own(&self) -> &Own {
        self.sandbox.own()
    }

    /// An `orch` command aimed at this scene.
    pub fn orch(&self) -> Command {
        orch_command_with(self.own().exe(), &self.root, &self.socket, &self.test_root)
    }

    /// The fragments every frontend's failure text must contain, whitespace
    /// normalised. `agent` selects the agent-context variant.
    pub fn expected_fragments(&self, agent: bool) -> Vec<String> {
        let root = self.root.display();
        if agent {
            return vec![format!(
                "The orch daemon for {root} is not running. Do not start it; \
                 report this to the owner and stop."
            )];
        }
        match self.cond {
            Cond::NoSocket | Cond::StaleSocket => vec![
                format!("No orch daemon is running for {root} ("),
                "Start it with: orch daemon start".to_owned(),
            ],
            Cond::Skew => vec![
                format!(
                    "No orch daemon is running for {root} (daemon is orch {bin} protocol {theirs}, \
                     this client is orch {bin} protocol {ours})",
                    bin = orch_proto::BINARY_VERSION,
                    theirs = SKEW_PROTOCOL,
                    ours = NATIVE_PROTOCOL,
                ),
                "Start it with: orch daemon stop, then orch daemon start".to_owned(),
            ],
        }
    }

    /// `text` is the uniform failure message of this scene.
    pub fn assert_uniform(&self, who: &str, text: &str, agent: bool) {
        let seen = normalize(text);
        for fragment in self.expected_fragments(agent) {
            assert!(
                seen.contains(&normalize(&fragment)),
                "{who}: missing {fragment:?} in:\n{text}"
            );
        }
        if agent {
            assert!(
                !seen.contains("Start it with") && !seen.contains("orch daemon start"),
                "{who}: an agent was told how to start the daemon:\n{text}"
            );
        }
    }

    /// The project tree and endpoint, to prove a failed client changed nothing.
    pub fn snapshot(&self) -> Snapshot {
        let data = native::data_dir(&self.root);
        Snapshot {
            project: tree(&self.root),
            data_tree: tree(&data),
            // Directory entries and file lengths alone cannot detect an
            // in-place write. Capture the database, its WAL and the record.
            db: file_bytes(&data.join("orch.db")),
            wal: file_bytes(&data.join("orch.db-wal")),
            record: file_bytes(&native::endpoint_record(&self.root)),
            sockets: harness_free(tree(self.socket.parent().unwrap())),
            endpoint: endpoint_identity(&self.socket),
        }
    }

    pub fn assert_untouched(&self, who: &str, before: &Snapshot) {
        let after = self.snapshot();
        assert!(
            after.endpoint == before.endpoint,
            "{who} touched the endpoint"
        );
        assert_tree_unchanged("project", &before.project, &after.project);
        assert_tree_unchanged("data", &before.data_tree, &after.data_tree);
        assert_bytes_unchanged("orch.db", before.db.as_deref(), after.db.as_deref());
        assert_bytes_unchanged("orch.db-wal", before.wal.as_deref(), after.wal.as_deref());
        assert_bytes_unchanged(
            "run/daemon.json",
            before.record.as_deref(),
            after.record.as_deref(),
        );
        assert_tree_unchanged("sockets", &before.sockets, &after.sockets);
    }
}

fn assert_bytes_unchanged(name: &str, before: Option<&[u8]>, after: Option<&[u8]>) {
    let length = |bytes: Option<&[u8]>| {
        bytes.map_or_else(|| "-".to_owned(), |bytes| bytes.len().to_string())
    };
    assert!(
        before == after,
        "fixture tree changed: data\nfixture entry: {name:?} {} {}",
        length(before),
        length(after),
    );
}

pub fn assert_tree_unchanged(
    label: &str,
    before: &BTreeMap<String, (bool, u64)>,
    after: &BTreeMap<String, (bool, u64)>,
) {
    if before == after {
        return;
    }
    let names: BTreeSet<_> = before.keys().chain(after.keys()).collect();
    let length = |entry: Option<&(bool, u64)>| {
        entry.map_or_else(|| "-".to_owned(), |(_, bytes)| bytes.to_string())
    };
    let mut changes = String::new();
    for name in names {
        let old = before.get(name);
        let new = after.get(name);
        if old != new {
            use std::fmt::Write as _;
            write!(
                changes,
                "\nfixture entry: {name:?} {} {}",
                length(old),
                length(new)
            )
            .expect("format fixture lengths");
        }
    }
    panic!("fixture tree changed: {label}{changes}");
}

/// The TUI pane fixture (`TuiPane`) writes its own wrapper, exit file and tmux
/// server socket into the socket directory; those are the harness's, not the
/// client's, so they are not part of "the client changed nothing".
fn harness_free(mut tree: BTreeMap<String, (bool, u64)>) -> BTreeMap<String, (bool, u64)> {
    tree.retain(|name, _| {
        !(name == "pane.sh" || name.starts_with("tui.exit") || name.starts_with("tmux-"))
    });
    tree
}

fn file_bytes(path: &Path) -> Option<Vec<u8>> {
    match fs::read(path) {
        Ok(bytes) => Some(bytes),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
        Err(error) => panic!("read fixture file {}: {error}", path.display()),
    }
}

pub struct Snapshot {
    project: BTreeMap<String, (bool, u64)>,
    data_tree: BTreeMap<String, (bool, u64)>,
    db: Option<Vec<u8>>,
    wal: Option<Vec<u8>>,
    record: Option<Vec<u8>>,
    sockets: BTreeMap<String, (bool, u64)>,
    endpoint: Option<(u64, u32, u64, i64)>,
}

pub fn normalize(text: &str) -> String {
    text.split_whitespace().collect::<Vec<_>>().join(" ")
}

/// `(relative path → (is_dir, size))`; mtimes excluded on purpose.
pub fn tree(root: &Path) -> BTreeMap<String, (bool, u64)> {
    fn walk(base: &Path, dir: &Path, out: &mut BTreeMap<String, (bool, u64)>) {
        let Ok(entries) = fs::read_dir(dir) else {
            return;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            let Ok(meta) = fs::symlink_metadata(&path) else {
                continue;
            };
            let rel = path
                .strip_prefix(base)
                .unwrap()
                .to_string_lossy()
                .into_owned();
            out.insert(
                rel,
                (meta.is_dir(), if meta.is_dir() { 0 } else { meta.len() }),
            );
            if meta.is_dir() {
                walk(base, &path, out);
            }
        }
    }
    let mut out = BTreeMap::new();
    walk(root, root, &mut out);
    out
}

pub fn endpoint_identity(socket: &Path) -> Option<(u64, u32, u64, i64)> {
    let meta = fs::symlink_metadata(socket).ok()?;
    Some((meta.ino(), meta.mode(), meta.len(), meta.mtime()))
}

// ── the no-spawn proof ─────────────────────────────────────────────────────

/// Ancestry is resolved from one snapshot, with a bound even for a malformed cycle.
fn descends_from(process: &Proc, ancestors: &[u32], table: &[Proc]) -> bool {
    let mut parent = process.ppid;
    for _ in 0..table.len() {
        if ancestors.contains(&parent) {
            return true;
        }
        let Some(found) = table.iter().find(|p| p.pid == parent) else {
            break;
        };
        parent = found.ppid;
    }
    false
}

/// The `orch` processes one test answers for, whatever else runs on the host.
///
/// The test runs `orch` from a name only it uses: a hard link in a directory of
/// its own. The product starts `orch` again only through `current_exe()`
/// (`daemon start --detach`, `orch web` sessions), so whatever a client leaves
/// behind runs from that same name, whatever its parent, session or working
/// directory. Another test's `orch` runs from another name. The shared binary
/// is this test's only while it works inside this test's private folders.
pub struct Own {
    dir: tempfile::TempDir,
    binaries: Vec<PathBuf>,
    private: [PathBuf; 2],
}

impl Own {
    /// A private name for the binary under test, for the project at `root`
    /// served at `socket`.
    pub fn new(root: &Path, socket: &Path) -> Own {
        // Beside the build output: a hard link cannot cross filesystems.
        let dir = tempfile::Builder::new()
            .prefix("own-")
            .tempdir_in(env!("CARGO_TARGET_TMPDIR"))
            .unwrap();
        let mut own = Own {
            dir,
            binaries: Vec::new(),
            private: [canonical(root), canonical(socket.parent().unwrap())],
        };
        own.link(Path::new(env!("CARGO_BIN_EXE_orch")), "orch");
        own
    }

    /// Give `exe` a private name too and return it.
    pub fn link(&mut self, exe: &Path, name: &str) -> PathBuf {
        // Canonical, because that is how `/proc/<pid>/exe` spells it.
        let path = self.dir.path().canonicalize().unwrap().join(name);
        fs::hard_link(exe, &path).unwrap_or_else(|err| {
            panic!("hard link {} to {}: {err}", exe.display(), path.display())
        });
        self.binaries.push(path.clone());
        path
    }

    /// The private name of the binary under test.
    pub fn exe(&self) -> &Path {
        &self.binaries[0]
    }

    /// This test's process: it runs from one of the private names, or it is the
    /// shared binary under test working in this test's private folders.
    pub fn holds(&self, process: &Proc) -> bool {
        self.binaries.iter().any(|exe| runs(process.pid, exe))
            || (runs(process.pid, &orch_exe()) && works_in(process.pid, &self.private))
    }

    /// The rows of `table` that are this test's `orch` processes.
    pub fn processes(&self, table: &[Proc]) -> Vec<Proc> {
        table.iter().filter(|p| self.holds(p)).copied().collect()
    }
}

/// A process-table baseline taken before a client runs.
pub struct Watch {
    known: HashSet<u32>,
}

impl Watch {
    pub fn begin() -> Watch {
        Watch {
            known: process_table().iter().map(|p| p.pid).collect(),
        }
    }

    /// New `orch` processes right now (the binary under test, by exact path).
    pub fn new_orch(&self) -> Vec<Proc> {
        orch_processes(&process_table())
            .into_iter()
            .filter(|p| !self.known.contains(&p.pid))
            .collect()
    }

    /// [`Watch::new_orch`] restricted to this sandbox's processes (its private
    /// names, or the shared binary working in its folders), for tests that run
    /// beside siblings in one binary (a sibling's daemon or `init` is not this
    /// test's spawn).
    pub fn new_orch_of(&self, sandbox: &Sandbox) -> Vec<Proc> {
        let private = [sandbox.root(), canonical(sandbox.short_dir())];
        let exe = orch_exe();
        process_table()
            .into_iter()
            .filter(|p| !self.known.contains(&p.pid))
            .filter(|p| {
                sandbox.own.as_ref().is_some_and(|own| own.holds(p))
                    || (runs(p.pid, &exe) && works_in(p.pid, &private))
            })
            .collect()
    }

    /// New processes of this scene, including reparented daemons.
    pub fn new_orch_in_scene(&self, scene: &Scene, clients: &[u32]) -> Vec<Proc> {
        let table = process_table();
        let exe = orch_exe();
        table
            .iter()
            .filter(|p| !self.known.contains(&p.pid))
            .filter(|p| {
                scene.own().holds(p)
                    || (runs(p.pid, &exe)
                        && (clients.contains(&p.pid) || descends_from(p, clients, &table)))
            })
            .copied()
            .collect()
    }

    pub fn assert_only_scene_clients(&self, who: &str, scene: &Scene, clients: &[u32]) {
        let offenders: Vec<_> = self
            .new_orch_in_scene(scene, clients)
            .into_iter()
            .filter(|p| !clients.contains(&p.pid))
            .collect();
        assert!(
            offenders.is_empty(),
            "{who} spawned an orch process: {offenders:?}"
        );
    }

    /// New `orch` processes of the test that owns `own`, detached ones too.
    pub fn new_own_orch(&self, own: &Own) -> Vec<Proc> {
        let mut table = process_table();
        table.retain(|p| !self.known.contains(&p.pid));
        own.processes(&table)
    }

    /// While a client is alive, the only new `orch` process of this test is the
    /// client itself: `<exe> <subcommand>` with the given pid(s).
    pub fn assert_only_own_clients(&self, who: &str, own: &Own, clients: &[u32]) {
        let offenders: Vec<_> = self
            .new_own_orch(own)
            .into_iter()
            .filter(|p| !clients.contains(&p.pid))
            .collect();
        assert!(
            offenders.is_empty(),
            "{who} spawned an orch process: {offenders:?}"
        );
    }

    /// After every client has exited, nothing new remains: not an orch
    /// process of this scene, and no process (other than tmux scaffolding)
    /// working inside the project or the socket directory.
    pub fn assert_nothing_left(&self, who: &str, scene: &Scene) {
        let table = process_table();
        let tmux = tmux_exe();
        let sleep = canonical(Path::new("/bin/sleep"));
        let is_tmux = |pid| tmux.as_ref().is_some_and(|tmux| runs(pid, tmux));
        let left: Vec<_> = table
            .iter()
            .filter(|p| !self.known.contains(&p.pid))
            .filter(|p| {
                scene.own().holds(p)
                    || (works_in(p.pid, &scene.own().private)
                        // The server, its pane shell and the parked pane.
                        && !is_tmux(p.pid)
                        && !is_tmux(p.ppid)
                        && !runs(p.pid, &sleep))
            })
            .collect();
        assert!(left.is_empty(), "{who} left a process behind: {left:?}");
    }
}

// ── CLI ────────────────────────────────────────────────────────────────────

pub struct CliRun {
    pub code: Option<i32>,
    pub stdout: String,
    pub stderr: String,
    pub pid: u32,
}

pub fn run_cli(scene: &Scene, args: &[&str], env: &[(&str, &str)]) -> CliRun {
    let mut cmd = scene.orch();
    cmd.args(args);
    for (key, value) in env {
        cmd.env(key, value);
    }
    let (out, pid) = output_and_pid(cmd, CALL);
    CliRun {
        code: out.status.code(),
        stdout: text(&out.stdout),
        stderr: text(&out.stderr),
        pid,
    }
}

// ── web ────────────────────────────────────────────────────────────────────

/// `orch web --no-auth` on an OS-assigned loopback port, run to completion.
pub fn run_web_preflight(scene: &Scene) -> CliRun {
    run_cli(scene, &["web", "--no-auth", "--bind", "127.0.0.1:0"], &[])
}

/// One HTTP/1.1 GET with a deadline. Returns `(status, body)`.
pub fn http_get(addr: &str, path: &str) -> std::io::Result<(u16, String)> {
    use std::io::Read;
    use std::net::TcpStream;
    let mut stream = TcpStream::connect(addr)?;
    stream.set_read_timeout(Some(CALL))?;
    write!(
        stream,
        "GET {path} HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\n\r\n"
    )?;
    let mut raw = Vec::new();
    let _ = stream.read_to_end(&mut raw);
    let raw = String::from_utf8_lossy(&raw).into_owned();
    let status = raw
        .split_whitespace()
        .nth(1)
        .and_then(|code| code.parse().ok())
        .unwrap_or(0);
    let body = raw.split("\r\n\r\n").nth(1).unwrap_or("").to_owned();
    Ok((status, body))
}

pub fn free_loopback_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

// ── MCP over stdio ─────────────────────────────────────────────────────────

/// A minimal hand-rolled JSON-RPC client for `orch mcp`: black box on stdout.
pub struct Mcp {
    child: Child,
    stdin: Option<std::process::ChildStdin>,
    lines: Receiver<String>,
    stderr: std::sync::Arc<std::sync::Mutex<String>>,
    next_id: u64,
    pub pid: u32,
}

pub const MCP_PROTOCOL: &str = "2025-11-25";

impl Mcp {
    pub fn spawn(mut cmd: Command, extra_args: &[&str]) -> Mcp {
        cmd.arg("mcp").args(extra_args);
        let mut child = cmd
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn `orch mcp`");
        let pid = child.id();
        let stdin = child.stdin.take();
        let stdout = child.stdout.take().unwrap();
        let mut stderr_pipe = child.stderr.take().unwrap();
        let (tx, lines) = mpsc::channel();
        std::thread::spawn(move || {
            for line in BufReader::new(stdout).lines() {
                let Ok(line) = line else { break };
                if tx.send(line).is_err() {
                    break;
                }
            }
        });
        let stderr = std::sync::Arc::new(std::sync::Mutex::new(String::new()));
        let sink = stderr.clone();
        std::thread::spawn(move || {
            let mut buf = [0_u8; 4096];
            while let Ok(read) = std::io::Read::read(&mut stderr_pipe, &mut buf) {
                if read == 0 {
                    break;
                }
                sink.lock()
                    .unwrap()
                    .push_str(&String::from_utf8_lossy(&buf[..read]));
            }
        });
        Mcp {
            child,
            stdin,
            lines,
            stderr,
            next_id: 1,
            pid,
        }
    }

    pub fn stderr(&self) -> String {
        self.stderr.lock().unwrap().clone()
    }

    fn write(&mut self, message: &Value) {
        let stdin = self.stdin.as_mut().expect("stdin open");
        writeln!(stdin, "{message}").expect("write to orch mcp");
        stdin.flush().expect("flush to orch mcp");
    }

    pub fn notify(&mut self, method: &str, params: Value) {
        self.write(&json!({"jsonrpc": "2.0", "method": method, "params": params}));
    }

    /// Send a request and wait (bounded) for the response with its id.
    pub fn request(&mut self, method: &str, params: Value) -> Value {
        let id = self.next_id;
        self.next_id += 1;
        self.write(&json!({"jsonrpc": "2.0", "id": id, "method": method, "params": params}));
        let deadline = Instant::now() + CALL;
        loop {
            let left = deadline
                .checked_duration_since(Instant::now())
                .unwrap_or_default();
            let line = self
                .lines
                .recv_timeout(left)
                .unwrap_or_else(|err| panic!("no response to {method}: {err}; {}", self.stderr()));
            let Ok(message) = serde_json::from_str::<Value>(&line) else {
                panic!("non-JSON on the MCP stdout: {line}");
            };
            if message["id"] == json!(id) {
                return message;
            }
        }
    }

    pub fn initialize(&mut self) -> Value {
        self.request(
            "initialize",
            json!({
                "protocolVersion": MCP_PROTOCOL,
                "capabilities": {},
                "clientInfo": {"name": "t2a-matrix", "version": "0.0.0"},
            }),
        )
    }

    pub fn call_tool(&mut self, name: &str, arguments: Value) -> Value {
        self.request("tools/call", json!({"name": name, "arguments": arguments}))
    }

    pub fn is_running(&mut self) -> bool {
        self.child.try_wait().unwrap().is_none()
    }

    /// Close stdin (EOF) and wait for the exit status under a deadline.
    pub fn finish(&mut self) -> Option<i32> {
        self.stdin = None;
        wait_for(CALL, "orch mcp to exit on EOF", || {
            self.child.try_wait().unwrap()
        })
        .code()
    }
}

impl Drop for Mcp {
    fn drop(&mut self) {
        if let Ok(pid) = i32::try_from(self.pid) {
            let _ = nix::sys::signal::killpg(
                nix::unistd::Pid::from_raw(pid),
                nix::sys::signal::Signal::SIGKILL,
            );
        }
        let _ = self.child.wait();
    }
}

/// The failure carried by an MCP response: `(text, whole response)`. A
/// JSON-RPC error and a tool result with `isError` are both failures; a
/// success is a test failure.
pub fn mcp_failure(who: &str, response: &Value) -> String {
    if response.get("error").is_some() {
        let error = &response["error"];
        return format!(
            "{} {}",
            error["message"].as_str().unwrap_or(""),
            error.get("data").map(Value::to_string).unwrap_or_default()
        );
    }
    assert_eq!(
        response["result"]["isError"],
        json!(true),
        "{who}: expected a failure, got {response}"
    );
    response["result"]["content"]
        .as_array()
        .map(|blocks| {
            blocks
                .iter()
                .filter_map(|b| b["text"].as_str())
                .collect::<Vec<_>>()
                .join("\n")
        })
        .unwrap_or_default()
}

/// The failure must say exit code 7 somewhere structured (error data or
/// structured content), not only in prose.
pub fn assert_mcp_exit_code_7(who: &str, response: &Value) {
    let flat = response.to_string().replace(' ', "");
    assert!(
        flat.contains("\"exit_code\":7"),
        "{who}: the MCP failure does not carry exit_code 7: {response}"
    );
}

// ── TUI in a private tmux ──────────────────────────────────────────────────

const TMUX_PATH: &str = "/usr/bin:/bin:/opt/homebrew/bin:/usr/local/bin";

/// Resolve before changing PATH: a bare program plus a changed PATH makes
/// Rust use fork/exec instead of posix_spawn. On macOS a concurrent MCP spawn
/// can inherit that fork's non-atomically CLOEXEC-marked exec-handshake pipe,
/// keeping Command::spawn blocked before our child deadline even exists.
/// The executable is fixed here; the child still gets the hermetic PATH.
pub fn tmux_command() -> Option<Command> {
    let bin = std::env::split_paths(std::ffi::OsStr::new(TMUX_PATH))
        .map(|dir| dir.join("tmux"))
        .find(|path| {
            path.is_file()
                && path.metadata().is_ok_and(|meta| {
                    std::os::unix::fs::PermissionsExt::mode(&meta.permissions()) & 0o111 != 0
                })
        })?;
    let mut cmd = Command::new(bin);
    // Keep the private-server marker used by teardown even with an absolute executable.
    cmd.arg0("tmux")
        .env_clear()
        .env("PATH", TMUX_PATH)
        .process_group(0);
    Some(cmd)
}

/// The tmux server's executable, as a process link spells it.
fn tmux_exe() -> Option<PathBuf> {
    tmux_command().map(|cmd| canonical(Path::new(cmd.get_program())))
}

pub fn tmux_available() -> bool {
    tmux_command()
        .is_some_and(|mut cmd| cmd.arg("-V").output().is_ok_and(|out| out.status.success()))
}

/// A private tmux server with `orch <args>` (e.g. `tui`) in one pane. The
/// pane records the client's exit status in a file and stays open so the last
/// screen can be read. Killed on drop.
pub struct TuiPane {
    name: String,
    dir: PathBuf,
    /// The tmux client's `HOME`: a `tmux-` entry that `harness_free` skips, so
    /// whatever the tmux binary caches there (Rosetta's AOT cache under
    /// `$HOME/.cache/rosetta` for an emulated x86_64 tmux on an aarch64 host)
    /// is not read as the orch client touching the socket directory.
    home: PathBuf,
    exit_file: PathBuf,
    /// The binary the pane runs.
    client: PathBuf,
    /// The project and socket folders: ownership needs a working directory here.
    private: [PathBuf; 2],
    // Retain the server and pane process-group leader while tmux answers.
    // Taking the record serialises RunGuard/Drop and makes cleanup idempotent.
    owned: std::sync::Mutex<Option<Vec<u32>>>,
}

/// Directory name, inside the socket directory, of the tmux client's `HOME`.
/// Must start with `tmux-` (see `harness_free`).
const TMUX_HOME: &str = "tmux-home";

impl TuiPane {
    pub fn launch(scene: &Scene, args: &str, extra_env: &[(&str, &str)]) -> TuiPane {
        Self::launch_exe(
            scene.own().exe(),
            &scene.root,
            &scene.socket,
            &scene.test_root,
            args,
            extra_env,
        )
    }

    /// Like [`TuiPane::launch`] for a project that is not a [`Scene`] (a
    /// running daemon's sandbox).
    pub fn launch_at(
        root: &Path,
        socket: &Path,
        test_root: &Path,
        args: &str,
        extra_env: &[(&str, &str)],
    ) -> TuiPane {
        let exe = Path::new(env!("CARGO_BIN_EXE_orch"));
        Self::launch_exe(exe, root, socket, test_root, args, extra_env)
    }

    fn launch_exe(
        client: &Path,
        root: &Path,
        socket: &Path,
        test_root: &Path,
        args: &str,
        extra_env: &[(&str, &str)],
    ) -> TuiPane {
        assert!(
            tmux_available(),
            "tmux is required for the TUI end-to-end tests and was not found on PATH \
             (macOS: brew install tmux; Linux: the distro's tmux package)"
        );
        let dir = test_root.to_path_buf();
        let name = format!(
            "t2a{}-{}",
            std::process::id(),
            dir.file_name().unwrap().to_string_lossy()
        );
        let exit_file = dir.join("tui.exit");
        let wrapper = dir.join("pane.sh");
        let extra: String = extra_env
            .iter()
            .map(|(k, v)| format!(" {k}='{v}'"))
            .collect();
        fs::write(
            &wrapper,
            format!(
                "#!/bin/sh\ncd '{root}'\nenv -i HOME='{root}/home' PATH=/usr/bin:/bin NO_COLOR=1 \
                 LANG=en_US.UTF-8 TERM=tmux-256color \
                 ORCHESTRY_GLOBAL_CONFIG_PATH='{root}/global.yml' ORCH_PROJECT_ROOT='{root}' \
                 ORCH_DATA_HOME='{data}' ORCH_SOCKET='{sock}' ORCH_TEST_SOCKET_ROOT='{dir}'{extra} \
                 '{exe}' {args}\nstatus=$?\necho $status > '{exit}.tmp' && mv '{exit}.tmp' '{exit}'\n\
                 exec sleep 600\n",
                root = root.display(),
                data = switch_fixture::data_home(root).display(),
                sock = socket.display(),
                dir = dir.display(),
                exe = client.display(),
                exit = exit_file.display(),
            ),
        )
        .unwrap();
        fs::set_permissions(
            &wrapper,
            std::os::unix::fs::PermissionsExt::from_mode(0o700),
        )
        .unwrap();
        let home = dir.join(TMUX_HOME);
        fs::create_dir_all(&home).unwrap();
        let pane = TuiPane {
            name,
            private: [canonical(root), canonical(&dir)],
            client: canonical(client),
            dir,
            home,
            exit_file,
            owned: std::sync::Mutex::new(Some(Vec::new())),
        };
        let ids = pane.run(&[
            "start-server",
            ";",
            "set-option",
            "-g",
            "default-terminal",
            "tmux-256color",
            ";",
            "new-session",
            "-P",
            "-F",
            "#{pid} #{pane_pid}",
            "-d",
            "-s",
            "t",
            "-x",
            "200",
            "-y",
            "50",
            wrapper.to_str().unwrap(),
        ]);
        *pane
            .owned
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(
            ids.split_whitespace()
                .filter_map(|id| id.parse().ok())
                .collect(),
        );
        assert_eq!(
            ids.split_whitespace().count(),
            2,
            "tmux did not return its server and pane pids: {ids}"
        );
        pane
    }

    pub(crate) fn cmd(&self) -> Command {
        let mut cmd = tmux_command().expect("tmux was available when this private pane launched");
        // The server keeps this working directory: cleanup relies on it.
        cmd.current_dir(&self.dir)
            .env("TMUX_TMPDIR", &self.dir)
            .env("ORCH_TEST_SOCKET_ROOT", &self.dir)
            .env("HOME", &self.home)
            .env("SHELL", "/bin/sh")
            .args(["-u", "-L", &self.name, "-f", "/dev/null"])
            // Its own process group, so `output_with_deadline` can kill a
            // tmux client that hangs (`killpg` of a non-leader is ESRCH and
            // the following `wait` would then hang with it).
            .process_group(0);
        cmd
    }

    fn run(&self, args: &[&str]) -> String {
        self.run_with_timeout(args, CALL)
    }

    fn run_with_timeout(&self, args: &[&str], timeout: Duration) -> String {
        let mut cmd = self.cmd();
        cmd.args(args);
        let out = output_with_deadline(cmd, timeout);
        assert!(out.status.success(), "tmux {args:?}: {}", text(&out.stderr));
        text(&out.stdout)
    }

    /// The pane's current text with wrapped lines joined.
    pub fn screen(&self) -> String {
        self.run(&["capture-pane", "-p", "-J", "-t", "t"])
    }

    pub fn screen_until(&self, deadline: Instant) -> String {
        self.run_with_timeout(
            &["capture-pane", "-p", "-J", "-t", "t"],
            CALL.min(deadline.saturating_duration_since(Instant::now())),
        )
    }

    pub fn wait_screen(&self, what: &str, ready: impl Fn(&str) -> bool) -> String {
        let deadline = Instant::now() + READY;
        loop {
            let screen = self.screen();
            if ready(&screen) {
                return screen;
            }
            assert!(
                Instant::now() < deadline,
                "timed out waiting for {what}; screen:\n{screen}"
            );
            std::thread::sleep(Duration::from_millis(50));
        }
    }

    pub fn keys(&self, keys: &[&str]) {
        let mut args = vec!["send-keys", "-t", "t"];
        args.extend_from_slice(keys);
        self.run(&args);
    }

    pub fn type_text(&self, text: &str) {
        self.run(&["send-keys", "-t", "t", "-l", text]);
    }

    /// The pid of the client in the pane (the child of the wrapper shell).
    pub fn client_pids(&self) -> Vec<u32> {
        let table = process_table();
        let owned = self
            .owned
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let pane = owned.as_ref().and_then(|ids| ids.get(1)).copied();
        table
            .iter()
            .filter(|p| runs(p.pid, &self.client))
            .filter(|p| pane.is_some_and(|pid| descends_from(p, &[pid], &table)))
            .map(|p| p.pid)
            .collect()
    }

    /// The private server's pid, retained at launch.
    pub fn server_pid(&self) -> Option<u32> {
        let owned = self
            .owned
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        owned.as_ref().and_then(|ids| ids.first()).copied()
    }

    /// `pid` runs something this fixture starts, inside its private folders.
    /// Necessary before a signal, on top of the pid being reached from a
    /// process or group the fixture started.
    pub fn holds(&self, pid: u32) -> bool {
        let shell = canonical(Path::new("/bin/sh"));
        let sleep = canonical(Path::new("/bin/sleep"));
        [
            tmux_exe(),
            Some(shell),
            Some(sleep),
            Some(self.client.clone()),
        ]
        .iter()
        .flatten()
        .any(|exe| runs(pid, exe))
            && works_in(pid, &self.private)
    }

    /// The client's exit status, once it has exited.
    pub fn exit_code(&self) -> i32 {
        wait_for(READY, "the pane's client to exit", || {
            fs::read_to_string(&self.exit_file)
                .ok()
                .and_then(|s| s.trim().parse().ok())
        })
    }

    pub fn has_exited(&self) -> bool {
        self.exit_file.exists()
    }

    /// Replace an exited client in its private pane, unless cleanup got there first.
    pub fn restart(&self, deadline: Instant) -> bool {
        let mut owned = self
            .owned
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let Some(roots) = owned.as_mut() else {
            return false;
        };
        fs::remove_file(&self.exit_file).expect("clear the previous client's exit status");
        let pid = self.run_with_timeout(
            &[
                "respawn-pane",
                "-k",
                "-t",
                "t",
                ";",
                "display-message",
                "-p",
                "-t",
                "t",
                "#{pane_pid}",
            ],
            CALL.min(deadline.saturating_duration_since(Instant::now())),
        );
        roots[1] = pid.trim().parse().expect("the replacement pane pid");
        true
    }
}

/// Short cleanup budget, independent of the 30 s assertion/driver budget.
const CLEANUP_CALL: Duration = Duration::from_secs(1);

/// Best-effort collection for destructors: no assertions, no unbounded child
/// wait, and no EOF wait. Regular temporary files avoid the inherited-pipe
/// hazard documented in `output_and_pid` (including after a child has exited).
pub fn cleanup_output(mut cmd: Command) -> std::io::Result<std::process::Output> {
    use std::io::{Read, Seek};
    let mut stdout = tempfile::tempfile()?;
    let mut stderr = tempfile::tempfile()?;
    let mut child = cmd
        .stdin(Stdio::null())
        .stdout(stdout.try_clone()?)
        .stderr(stderr.try_clone()?)
        .spawn()?;
    let deadline = Instant::now() + CLEANUP_CALL;
    let status = loop {
        match child.try_wait() {
            Ok(Some(status)) => break status,
            Ok(None) if Instant::now() < deadline => {
                std::thread::sleep(Duration::from_millis(5));
            }
            result => {
                if let Ok(pid) = i32::try_from(child.id()) {
                    let _ = nix::sys::signal::killpg(
                        nix::unistd::Pid::from_raw(pid),
                        nix::sys::signal::Signal::SIGKILL,
                    );
                }
                let _ = child.kill();
                let reap = Instant::now() + Duration::from_millis(100);
                while matches!(child.try_wait(), Ok(None)) && Instant::now() < reap {
                    std::thread::sleep(Duration::from_millis(5));
                }
                return Err(result.err().unwrap_or_else(|| {
                    std::io::Error::new(std::io::ErrorKind::TimedOut, "cleanup command exceeded 1s")
                }));
            }
        }
    };
    stdout.rewind()?;
    stderr.rewind()?;
    let mut out = std::process::Output {
        status,
        stdout: Vec::new(),
        stderr: Vec::new(),
    };
    stdout.take(1024 * 1024).read_to_end(&mut out.stdout)?;
    stderr.take(1024 * 1024).read_to_end(&mut out.stderr)?;
    Ok(out)
}

impl TuiPane {
    /// Kill only this fixture's server and pane tree, even when tmux no longer
    /// answers. At most three 1 s commands plus 100 ms reap grace per timeout.
    /// Candidates come from the pids retained at launch or reported by the
    /// private socket, their pane group and their children; each must also pass
    /// [`TuiPane::holds`]. A live one that does not is reported and left alone.
    /// This is called during unwinding, so errors must never become panics.
    pub fn terminate(&self) {
        let mut owned = self
            .owned
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let Some(mut roots) = owned.take() else {
            return;
        };
        let mut list = self.cmd();
        list.args(["list-panes", "-a", "-F", "#{pid} #{pane_pid}"]);
        if let Ok(out) = cleanup_output(list)
            && out.status.success()
        {
            roots.extend(
                text(&out.stdout)
                    .split_whitespace()
                    .filter_map(|id| id.parse::<u32>().ok()),
            );
        }
        if roots.is_empty() {
            eprintln!(
                "tui pane cleanup: no pid retained and the private server did not list one; \
                 nothing is signalled beyond kill-server"
            );
        }
        let pane_group = roots.get(1).copied();
        // A bounded, non-panicking ps: numbers only.
        let mut ps = Command::new("/bin/ps");
        ps.args(TABLE).process_group(0);
        let table = cleanup_output(ps)
            .ok()
            .filter(|out| out.status.success())
            .map(|out| parse_table(&out.stdout))
            .unwrap_or_default();
        let mut seen = HashSet::new();
        let mut candidates: Vec<u32> = roots
            .into_iter()
            .chain(
                table
                    .iter()
                    .filter(|p| Some(p.pgid) == pane_group)
                    .map(|p| p.pid),
            )
            .filter(|pid| seen.insert(*pid))
            .collect();
        let mut i = 0;
        while i < candidates.len() {
            let parent = candidates[i];
            candidates.extend(
                table
                    .iter()
                    .filter(|p| p.ppid == parent && seen.insert(p.pid))
                    .map(|p| p.pid),
            );
            i += 1;
        }
        let (doomed, unproven): (Vec<u32>, Vec<u32>) =
            candidates.into_iter().partition(|pid| self.holds(*pid));
        let group_owned = pane_group.filter(|pid| doomed.contains(pid));
        let mut kill = self.cmd();
        kill.arg("kill-server");
        let _ = cleanup_output(kill);
        // The wrapper's foreground TUI shares the pane's process group; keep
        // this fallback even if ps failed or kill-server reparented the TUI.
        if let Some(pid) = group_owned.and_then(|pid| i32::try_from(pid).ok()) {
            let _ = nix::sys::signal::killpg(
                nix::unistd::Pid::from_raw(pid),
                nix::sys::signal::Signal::SIGKILL,
            );
        }
        for pid in doomed.into_iter().rev() {
            if self.holds(pid) {
                force_kill(pid);
            }
        }
        for pid in unproven.into_iter().filter(|pid| is_alive(*pid)) {
            eprintln!("tui pane cleanup: pid {pid} left running, ownership not proven");
        }
    }
}

impl Drop for TuiPane {
    fn drop(&mut self) {
        self.terminate();
    }
}
