//! `agent|task update|patch` and `config update|patch`: replace or merge-patch
//! a live definition from a JSON or YAML file (or stdin).
//!
//! Everything here drives the real `orch` binary in a throwaway project with a
//! throwaway `HOME`, `PATH=/usr/bin:/bin` (no agent CLIs) and `shell` agents
//! that are never run. Failure cases assert the strongest "nothing happened"
//! evidence the client offers: the listed entities, their bytes and revisions,
//! and the config definition with the revision of each setting are all equal
//! afterwards.
//!
//! Every mutation command is a daemon RPC since S2a-cli, so `project()` starts
//! an explicit test daemon on an isolated socket right after `orch init` (see
//! `tests/common/daemon.rs`) and stops it, process-table checked, when the
//! `Project` drops. The snapshots below are reads through `orch-client` on
//! that socket. State no operation can produce is written through the storage
//! port while the daemon is stopped, and the stored config rows are read there
//! the same way. Publication faults are database triggers, installed from
//! outside the running daemon.

use std::fmt::Debug;
use std::fs;
use std::future::Future;
use std::io::Write;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};
use std::sync::Arc;

use assert_cmd::prelude::*;
use orch_client::ClientConfig;
use orch_client::lane::Connection;
use orch_client::protocol3::ordinary::OrdinarySession;
use orch_core::store::{
    Caller, ConfigEntry, Entity, EntityKind, Filter, Lane, PageRequest, Principal, Record, Storage,
    StorageExt,
};
use orch_domain::{Agent, Task};
use orch_infra::data_dir::{DataDir, Holder, LockKind};
use orch_infra::sqlite::{SqliteStorage, StorageOptions};
use orch_proto::bounded::Id;
use orch_proto::handshake::{self, CallerKind, SessionMode};
use orch_proto::ops::args;
use orch_proto::v3::config_definition::DefinitionDocument3;
use orch_proto::v3::revision::{Revision, Versioned};
use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::{Value, json};

#[path = "common/daemon.rs"]
mod daemon;
use daemon::TestDaemon;

// ── Harness ────────────────────────────────────────────────────────────────

struct Project {
    // Dropped first: the daemon stops before its project directory goes.
    daemon: Option<TestDaemon>,
    dir: tempfile::TempDir,
}

impl Drop for Project {
    fn drop(&mut self) {
        daemon::unregister_project(&self.root());
    }
}

fn project() -> Project {
    let dir = tempfile::Builder::new()
        .prefix("orch-update-patch-")
        .tempdir()
        .expect("tempdir");
    assert!(
        !dir.path()
            .ancestors()
            .any(|d| d.join(".orchestry").is_dir()),
        "the tmpdir has an .orchestry ancestor; point TMPDIR outside any ORCH project"
    );
    fs::create_dir_all(dir.path().join("home")).expect("home");
    fs::create_dir_all(dir.path().join("p")).expect("project dir");
    daemon::switch_fixture::prepare_data_home(&dir.path().join("p"));
    let mut p = Project { daemon: None, dir };
    p.ok(&["init", "--name", "up", "--adapter", "shell"]);
    // `agent|task|config update|patch` are daemon RPCs since S2a-cli: the
    // explicit test daemon runs before any mutation is issued.
    let daemon = TestDaemon::start(&p.root(), &p.dir.path().join("home"));
    daemon::register_project(&p.root(), &daemon);
    p.daemon = Some(daemon);
    p
}

impl Project {
    fn root(&self) -> PathBuf {
        self.dir.path().join("p")
    }

    fn store(&self) -> PathBuf {
        self.root().join(".orchestry")
    }

    fn command(&self) -> Command {
        let mut command = Command::cargo_bin("orch").expect("the orch binary");
        command
            .current_dir(self.root())
            .env("HOME", self.dir.path().join("home"))
            .env(
                "ORCHESTRY_GLOBAL_CONFIG_PATH",
                self.dir.path().join("home/global.yml"),
            )
            .env("NO_COLOR", "1")
            .env("PATH", "/usr/bin:/bin")
            .env_remove("RUST_LOG")
            .env_remove("ORCHESTRY_DEBUG");
        daemon::switch_fixture::apply_paths(&mut command, &self.root());
        daemon::apply_for(&self.root(), &mut command);
        command
    }

    fn run(&self, args: &[&str]) -> Output {
        self.command()
            .args(args)
            .stdin(Stdio::null())
            .output()
            .expect("run orch")
    }

    fn run_stdin(&self, args: &[&str], stdin: &[u8]) -> Output {
        let mut child = self
            .command()
            .args(args)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn orch");
        // A command that rejects its input may exit before reading all of an
        // oversized body; a broken pipe there is expected.
        let _ = child.stdin.take().expect("stdin").write_all(stdin);
        child.wait_with_output().expect("wait orch")
    }

    fn ok(&self, args: &[&str]) -> Output {
        let out = self.run(args);
        assert_success(&out, args);
        out
    }

    fn json(&self, args: &[&str]) -> Value {
        let mut all = args.to_vec();
        all.push("--json");
        serde_json::from_slice(&self.ok(&all).stdout).expect("json output")
    }

    /// Write `body` under the project dir (outside `.orchestry`) and return its path.
    fn file(&self, name: &str, body: impl AsRef<[u8]>) -> PathBuf {
        let path = self.dir.path().join(name);
        fs::write(&path, body).expect("write input");
        path
    }

    fn agent(&self, name: &str) -> String {
        self.json(&[
            "agent",
            "add",
            name,
            "--adapter",
            "shell",
            "--command",
            "true",
            "--role",
            "old role",
        ])["id"]
            .as_str()
            .expect("agent id")
            .to_owned()
    }

    fn task(&self, title: &str) -> String {
        self.json(&[
            "task",
            "add",
            title,
            "--description",
            "old body",
            "--priority",
            "2",
            "--labels",
            "a,b",
        ])["id"]
            .as_str()
            .expect("task id")
            .to_owned()
    }

    /// The permission bits of `name` in the project's data directory.
    fn data_mode(&self, name: &str) -> u32 {
        let path = daemon::native::data_dir(&self.root()).join(name);
        fs::metadata(path)
            .expect("data directory file")
            .permissions()
            .mode()
            & 0o777
    }

    /// The database and its two WAL files, which hold every definition.
    fn assert_database_is_owner_only(&self) {
        for name in ["orch.db", "orch.db-wal", "orch.db-shm"] {
            assert_eq!(self.data_mode(name), 0o600, "{name}");
        }
    }

    /// Run `statements` on the database of the running daemon.
    fn run_sql(&self, statements: &str) {
        let output = Command::new("/usr/bin/python3")
            .env_clear()
            .env("HOME", self.dir.path().join("home"))
            .env("TMPDIR", self.dir.path())
            .args([
                "-I",
                "-c",
                "import sqlite3,sys;c=sqlite3.connect(sys.argv[1]);c.executescript(sys.argv[2]);c.commit()",
            ])
            .arg(daemon::native::data_dir(&self.root()).join("orch.db"))
            .arg(statements)
            .output()
            .expect("python3 changes the fixture database");
        assert!(output.status.success(), "{}", stderr(&output));
    }

    /// Make the database abort every insert into and update of `table`.
    fn refuse_publication(&self, table: &str) {
        self.run_sql(&format!(
            "CREATE TRIGGER refuse_insert BEFORE INSERT ON {table} \
             BEGIN SELECT RAISE(ABORT,'synthetic publication fault'); END; \
             CREATE TRIGGER refuse_update BEFORE UPDATE ON {table} \
             BEGIN SELECT RAISE(ABORT,'synthetic publication fault'); END;"
        ));
    }

    fn allow_publication(&self) {
        self.run_sql("DROP TRIGGER refuse_insert; DROP TRIGGER refuse_update;");
    }

    /// Write the inert row in which `orch import` keeps the keys of a 1.0 file
    /// that 1.1 does not know (R70).
    fn store_legacy_config(&mut self, value: &str) {
        self.with_daemon_stopped(|root| block_on(write_legacy_config(root, value.to_owned())));
    }

    /// What the stored inert row holds.
    fn legacy_config(&mut self) -> Value {
        let rows = self.stored_config();
        let text = row_value(&rows, LEGACY_CONFIG).expect("the legacy row");
        serde_json::from_str(text).expect("legacy json")
    }

    fn client_status(&self) -> orch_client::protocol3::ordinary::StatusSummary3 {
        daemon::native::with_client(
            &self.root(),
            self.daemon.as_ref().expect("project daemon").socket(),
            async |client| {
                client
                    .status_get(orch_proto::ops::args::StatusGetArgs {})
                    .await
                    .expect("versioned project status")
            },
        )
    }

    /// A client of the running test daemon, given its socket explicitly.
    fn client_config(&self) -> ClientConfig {
        let daemon = self.daemon.as_ref().expect("the daemon is running");
        ClientConfig {
            cwd: daemon.root().to_path_buf(),
            project_root: Some(daemon.root().to_path_buf()),
            socket: Some(daemon.socket().to_path_buf()),
            test_socket_root: Some(daemon.socket_dir().to_path_buf()),
            caller: handshake::Caller {
                kind: CallerKind::Cli,
                agent_id: None,
                pid: None,
            },
            mode: SessionMode::Normal,
            agent_context: false,
        }
    }

    async fn session(&self) -> OrdinarySession {
        OrdinarySession::connect(&self.client_config())
            .await
            .expect("client session")
    }

    /// Every entity of `kind` as the client shows it, in listed order: its id,
    /// its revision (which any write raises) and its bytes.
    fn snapshot(&self, kind: &str) -> Vec<Seen> {
        block_on(async {
            let mut lists = Connection::connect(&self.client_config())
                .await
                .expect("client connection");
            let mut session = self.session().await;
            let mut seen = Vec::new();
            match kind {
                "agents" => {
                    let agents = lists
                        .request(args::AgentListArgs {})
                        .await
                        .expect("agent.list");
                    for agent in agents {
                        let read = read_agent(&mut session, &agent.id).await;
                        seen.push(Seen::new(&read.entity.id, read.revision, &read.entity));
                    }
                }
                "tasks" => {
                    let tasks = lists
                        .request(args::TaskListArgs {
                            status: None,
                            goal_id: None,
                        })
                        .await
                        .expect("task.list");
                    for task in tasks {
                        let read = read_task(&mut session, &task.id).await;
                        seen.push(Seen::new(&read.entity.id, read.revision, &read.entity));
                    }
                }
                other => panic!("no snapshot of {other}"),
            }
            seen
        })
    }

    fn config_bytes(&self) -> Vec<u8> {
        block_on(async { config_bytes_of(&mut self.session().await).await })
    }

    fn config_value(&self) -> Value {
        block_on(async {
            let definition = read_definition(&mut self.session().await).await;
            serde_json::from_str(&definition.document).expect("config document")
        })
    }

    /// Replace `from` with `to` in the YAML form of a stored entity (a stand-in
    /// for state the CLI cannot reach from outside: a running agent, an
    /// imported unnormalised name). The client must then show what it showed
    /// before with the same replacement: it adds values of its own on read, such
    /// as the host capability, and those are not written to the row.
    fn edit_entity(&mut self, kind: &str, id: &str, from: &str, to: &str) {
        match kind {
            "agents" => {
                let before = block_on(async { read_agent(&mut self.session().await, id).await });
                let expected: Agent = replaced(&before.entity, from, to);
                self.write_with_daemon_stopped(EntityKind::Agent, id, before.revision, |row| {
                    let Entity::Agent(agent) = row else {
                        panic!("{id} is not an agent row");
                    };
                    Entity::Agent(Box::new(replaced(&*agent, from, to)))
                });
                let after = block_on(async { read_agent(&mut self.session().await, id).await });
                assert_eq!(after.entity, expected, "the client does not show the edit");
                assert_eq!(after.revision.get(), before.revision.get() + 1);
            }
            "tasks" => {
                let before = block_on(async { read_task(&mut self.session().await, id).await });
                let expected: Task = replaced(&before.entity, from, to);
                self.write_with_daemon_stopped(EntityKind::Task, id, before.revision, |row| {
                    let Entity::Task(task) = row else {
                        panic!("{id} is not a task row");
                    };
                    Entity::Task(Box::new(replaced(&*task, from, to)))
                });
                let after = block_on(async { read_task(&mut self.session().await, id).await });
                assert_eq!(after.entity, expected, "the client does not show the edit");
                assert_eq!(after.revision.get(), before.revision.get() + 1);
            }
            other => panic!("no edit of {other}"),
        }
    }

    /// Stop the daemon, update one row through the storage port as the owner,
    /// and start a new daemon on a new socket.
    fn write_with_daemon_stopped(
        &mut self,
        kind: EntityKind,
        id: &str,
        shown: Revision,
        edit: impl FnOnce(Entity) -> Entity,
    ) {
        self.with_daemon_stopped(|root| block_on(update_stored(root, kind, id, shown, edit)));
    }

    /// Every stored config row, in key order: key, value text, revision and
    /// position. Unlike `config_bytes` it also holds a row that no client read
    /// names and a row that stores `null`.
    fn stored_config(&mut self) -> Vec<Record> {
        self.with_daemon_stopped(|root| block_on(read_stored_config(root)))
    }

    /// Stop the daemon, run `work` on the project at its root, and start a new
    /// daemon on a new socket.
    fn with_daemon_stopped<T>(&mut self, work: impl FnOnce(&Path) -> T) -> T {
        let root = self.root();
        daemon::unregister_project(&root);
        self.daemon
            .take()
            .expect("the daemon is running")
            .shutdown();
        let done = work(&root);
        let daemon = TestDaemon::start(&root, &self.dir.path().join("home"));
        daemon::register_project(&root, &daemon);
        self.daemon = Some(daemon);
        done
    }
}

/// One entity as a snapshot holds it.
#[derive(Debug, PartialEq, Eq)]
struct Seen {
    id: String,
    revision: u64,
    bytes: Vec<u8>,
}

impl Seen {
    fn new(id: &str, revision: Revision, entity: &impl Serialize) -> Self {
        Self {
            id: id.to_owned(),
            revision: revision.get(),
            bytes: serde_json::to_vec(entity).expect("entity bytes"),
        }
    }
}

fn block_on<T>(future: impl Future<Output = T>) -> T {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("runtime")
        .block_on(future)
}

/// The config definition and, for each setting it shows, the value and row
/// revision, so that writing a value again is visible too.
async fn config_bytes_of(session: &mut OrdinarySession) -> Vec<u8> {
    let definition = read_definition(session).await;
    let document: Value = serde_json::from_str(&definition.document).expect("config document");
    let mut settings = Vec::new();
    for key in setting_keys("", &document) {
        let id = Id::new(key.as_str()).expect("setting key");
        settings.push(
            session
                .config_get(args::ConfigGetArgs { key: id })
                .await
                .expect("config.get"),
        );
    }
    serde_json::to_vec(&(definition, settings)).expect("config bytes")
}

/// The storage of the pointed project at `root` and its owner as the caller. No
/// daemon may be running: this takes the data directory's lock.
fn open_stored(root: &Path) -> (SqliteStorage, Caller) {
    let pointer = fs::read_to_string(root.join(".orch-project")).expect("project pointer");
    let project_id = pointer.trim_end();
    let data =
        orch_client::resolve_data_dir(None, &daemon::switch_fixture::data_home(root), project_id)
            .expect("data directory");
    let holder = Holder {
        kind: LockKind::Daemon,
        pid: std::process::id(),
        started_at: "synthetic".into(),
        binary_version: "test".into(),
        executable: "update_patch fixture".into(),
    };
    let data = DataDir::acquire(&data, &holder).expect("the data directory is free");
    let storage =
        SqliteStorage::open(Arc::new(data), StorageOptions::default()).expect("open storage");
    let owner = Caller {
        project: project_id.into(),
        principal: Principal::Owner {
            identity: nix::unistd::geteuid().to_string(),
        },
    };
    (storage, owner)
}

/// Update one row through the storage port, as the owner.
async fn update_stored(
    root: &Path,
    kind: EntityKind,
    id: &str,
    shown: Revision,
    edit: impl FnOnce(Entity) -> Entity,
) {
    let (storage, owner) = open_stored(root);
    let snapshot = storage.read(owner.clone()).await.expect("read snapshot");
    let record = snapshot
        .get(kind, id)
        .await
        .expect("read record")
        .expect("the record exists");
    drop(snapshot);
    assert_eq!(
        record.revision.get(),
        shown.get(),
        "client and store differ"
    );
    let expected = record.revision;
    let entity = edit(record.entity);
    storage
        .transaction(owner, Lane::Entities, move |unit| {
            unit.update(entity, expected).map(drop)
        })
        .await
        .expect("update the row");
    storage.close().await.expect("close storage");
}

/// Every config row of the project, all pages of one snapshot.
async fn read_stored_config(root: &Path) -> Vec<Record> {
    let (storage, owner) = open_stored(root);
    let snapshot = storage.read(owner).await.expect("read snapshot");
    let mut page = PageRequest::default();
    let mut rows = Vec::new();
    loop {
        let listed = snapshot
            .list(&Filter::Config, &page)
            .await
            .expect("list config rows");
        rows.extend(listed.items);
        let Some(next) = listed.next_cursor else {
            break;
        };
        page.cursor = Some(next);
    }
    drop(snapshot);
    storage.close().await.expect("close storage");
    rows
}

const LEGACY_CONFIG: &str = "legacy.config";

/// Create or replace the inert row through the storage port, as the owner.
async fn write_legacy_config(root: &Path, value: String) {
    let (storage, owner) = open_stored(root);
    let snapshot = storage.read(owner.clone()).await.expect("read snapshot");
    let row = snapshot
        .get(EntityKind::Config, LEGACY_CONFIG)
        .await
        .expect("read the legacy row");
    drop(snapshot);
    let entity = Entity::Config(ConfigEntry {
        key: LEGACY_CONFIG.into(),
        value,
    });
    storage
        .transaction(owner, Lane::Entities, move |unit| match row {
            Some(row) => unit.update(entity, row.revision).map(drop),
            None => unit.create(entity).map(drop),
        })
        .await
        .expect("write the legacy row");
    storage.close().await.expect("close storage");
}

/// The value text of the stored row `key`.
fn row_value<'a>(rows: &'a [Record], key: &str) -> Option<&'a str> {
    rows.iter().find_map(|row| match &row.entity {
        Entity::Config(entry) if entry.key == key => Some(entry.value.as_str()),
        _ => None,
    })
}

async fn read_agent(session: &mut OrdinarySession, id: &str) -> Versioned<Agent> {
    session
        .agent_get(args::AgentGetArgs {
            id: Id::new(id).expect("agent id"),
            effective: false,
        })
        .await
        .expect("agent.get")
        .agent
}

async fn read_task(session: &mut OrdinarySession, id: &str) -> Versioned<Task> {
    session
        .task_get(args::TaskGetArgs {
            id: Id::new(id).expect("task id"),
        })
        .await
        .expect("task.get")
}

async fn read_definition(session: &mut OrdinarySession) -> DefinitionDocument3 {
    session
        .config_definition_get(args::ConfigDefinitionGetArgs {})
        .await
        .expect("config.definition.get")
}

/// The dotted key of every leaf of a config document.
fn setting_keys(prefix: &str, value: &Value) -> Vec<String> {
    match value {
        Value::Object(map) => map
            .iter()
            .flat_map(|(name, child)| {
                let key = if prefix.is_empty() {
                    name.clone()
                } else {
                    format!("{prefix}.{name}")
                };
                setting_keys(&key, child)
            })
            .collect(),
        _ => vec![prefix.to_owned()],
    }
}

/// `entity` with the first `from` of its YAML form replaced by `to`. The
/// unedited form must read back equal, so only the replacement changes it.
fn replaced<T>(entity: &T, from: &str, to: &str) -> T
where
    T: Serialize + DeserializeOwned + PartialEq + Debug,
{
    let text = serde_yaml_ng::to_string(entity).expect("entity yaml");
    let unedited: T = serde_yaml_ng::from_str(&text).expect("entity yaml reads back");
    assert_eq!(&unedited, entity);
    assert!(text.contains(from), "{from:?} not in {text}");
    let edited: T = serde_yaml_ng::from_str(&text.replacen(from, to, 1)).expect("edited entity");
    assert_ne!(&edited, entity, "replacing {from:?} changed nothing");
    edited
}

fn stdout(out: &Output) -> String {
    String::from_utf8_lossy(&out.stdout).into_owned()
}

fn stderr(out: &Output) -> String {
    String::from_utf8_lossy(&out.stderr).into_owned()
}

fn assert_success(out: &Output, args: &[&str]) {
    assert!(
        out.status.success(),
        "{args:?} exited {:?}\nstdout: {}\nstderr: {}",
        out.status.code(),
        stdout(out),
        stderr(out)
    );
}

/// A rejection is a usage/validation failure (exit 2) that says nothing was updated.
fn assert_rejected(out: &Output, needle: &str) {
    assert_eq!(
        out.status.code(),
        Some(2),
        "expected exit 2\nstdout: {}\nstderr: {}",
        stdout(out),
        stderr(out)
    );
    assert!(
        stderr(out).contains(needle),
        "stderr lacks {needle:?}: {}",
        stderr(out)
    );
    assert!(
        !stdout(out).contains("Updated"),
        "a rejected command reported success: {}",
        stdout(out)
    );
}

// ── agent update ───────────────────────────────────────────────────────────

#[test]
fn agent_update_from_json_file_replaces_the_definition() {
    let p = project();
    let id = p.agent("alpha");
    let file = p.file(
        "def.json",
        r#"{"name":"alpha2","adapter":"shell","role":"new role","config":{"command":"echo hi"}}"#,
    );
    p.ok(&["agent", "update", &id, "-f", file.to_str().unwrap()]);
    let shown = p.json(&["agent", "show", &id]);
    assert_eq!(shown["name"], "alpha2");
    assert_eq!(shown["role"], "new role");
    assert_eq!(shown["config"], json!({"command": "echo hi"}));
}

#[test]
fn agent_update_from_yaml_file_replaces_the_definition() {
    let p = project();
    let id = p.agent("alpha");
    let file = p.file(
        "def.yaml",
        "name: from-yaml\nadapter: shell\nconfig:\n  command: echo yaml\n  max_turns: 7\n",
    );
    p.ok(&["agent", "update", &id, "-f", file.to_str().unwrap()]);
    let shown = p.json(&["agent", "show", &id]);
    assert_eq!(shown["name"], "from-yaml");
    assert_eq!(shown["config"]["max_turns"], 7);
}

#[test]
fn agent_update_omitting_an_optional_field_clears_it() {
    let p = project();
    let id = p.agent("alpha");
    let file = p.file(
        "def.json",
        r#"{"name":"alpha","adapter":"shell","config":{"command":"true"}}"#,
    );
    p.ok(&["agent", "update", &id, "-f", file.to_str().unwrap()]);
    let shown = p.json(&["agent", "show", &id]);
    // `role` and the `agent add` defaults (max_turns, ...) were not restated.
    assert!(shown.get("role").is_none(), "role survived: {shown}");
    assert!(shown["config"].get("max_turns").is_none(), "{shown}");
}

#[test]
fn agent_update_reads_yaml_from_stdin_when_the_file_is_dash() {
    let p = project();
    let id = p.agent("alpha");
    let body = b"name: via-stdin\nadapter: shell\nconfig:\n  command: echo stdin\n";
    let out = p.run_stdin(&["agent", "update", &id, "-f", "-"], body);
    assert_success(&out, &["agent", "update", "-f", "-"]);
    assert_eq!(p.json(&["agent", "show", &id])["name"], "via-stdin");
}

#[test]
fn agent_update_stdin_starting_with_a_brace_is_parsed_as_json() {
    let p = project();
    let id = p.agent("alpha");
    let body = br#"{"name":"braced","adapter":"shell","config":{"command":"x"}}"#;
    let out = p.run_stdin(&["agent", "update", &id, "-f", "-"], body);
    assert_success(&out, &["agent", "update", "-f", "-"]);
    assert_eq!(p.json(&["agent", "show", &id])["name"], "braced");
}

#[test]
fn agent_update_accepts_its_own_full_show_output_as_input() {
    let p = project();
    let id = p.agent("alpha");
    let before = p.snapshot("agents");
    let shown = p.ok(&["agent", "show", &id, "--json"]).stdout;
    let file = p.file("show.json", shown);
    p.ok(&["agent", "update", &id, "-f", file.to_str().unwrap()]);
    // Equal read-only echoes (id, status, stats, ...) are ignored; the
    // definition did not change, so nothing was written.
    assert_eq!(p.snapshot("agents"), before);
}

#[test]
fn agent_update_from_yaml_show_output_round_trips() {
    let p = project();
    let id = p.agent("alpha");
    let before = p.snapshot("agents");
    let shown = p.ok(&["agent", "show", &id, "--yaml"]).stdout;
    let file = p.file("show.yaml", shown);
    p.ok(&["agent", "update", &id, "-f", file.to_str().unwrap()]);
    assert_eq!(p.snapshot("agents"), before);
}

#[test]
fn agent_update_rejects_a_changed_read_only_echo() {
    let p = project();
    let id = p.agent("alpha");
    let mut shown: Value = p.json(&["agent", "show", &id]);
    shown["status"] = json!("running");
    let file = p.file("show.json", shown.to_string());
    let before = p.snapshot("agents");
    let out = p.run(&["agent", "update", &id, "-f", file.to_str().unwrap()]);
    assert_rejected(&out, "status: read-only field");
    assert_eq!(p.snapshot("agents"), before);
}

#[test]
fn agent_update_rejects_explicit_nulls() {
    let p = project();
    let id = p.agent("alpha");
    let file = p.file(
        "def.json",
        r#"{"name":"a","adapter":"shell","role":null,"config":{"command":"x"}}"#,
    );
    let before = p.snapshot("agents");
    let out = p.run(&["agent", "update", &id, "-f", file.to_str().unwrap()]);
    assert_rejected(&out, "null is not allowed");
    assert_eq!(p.snapshot("agents"), before);
}

#[test]
fn agent_update_requires_name_adapter_and_config() {
    for (case, body) in [
        ("no name", r#"{"adapter":"shell","config":{"command":"x"}}"#),
        ("no adapter", r#"{"name":"n","config":{"command":"x"}}"#),
        ("no config", r#"{"name":"n","adapter":"shell"}"#),
        (
            "blank name",
            r#"{"name":"  ","adapter":"shell","config":{"command":"x"}}"#,
        ),
    ] {
        let p = project();
        let id = p.agent("alpha");
        let file = p.file("def.json", body);
        let before = p.snapshot("agents");
        let out = p.run(&["agent", "update", &id, "-f", file.to_str().unwrap()]);
        assert_rejected(&out, "required");
        assert_eq!(p.snapshot("agents"), before, "{case}");
    }
}

#[test]
fn agent_update_to_shell_without_a_command_is_refused() {
    let p = project();
    let id = p.agent("alpha");
    let file = p.file(
        "def.json",
        r#"{"name":"alpha","adapter":"shell","config":{}}"#,
    );
    let before = p.snapshot("agents");
    let out = p.run(&["agent", "update", &id, "-f", file.to_str().unwrap()]);
    assert_rejected(&out, "Shell agents require a command");
    assert_eq!(p.snapshot("agents"), before);
}

#[test]
fn agent_update_to_another_agents_name_is_refused() {
    let p = project();
    let id = p.agent("alpha");
    p.agent("beta");
    let file = p.file(
        "def.json",
        r#"{"name":"beta","adapter":"shell","config":{"command":"x"}}"#,
    );
    let before = p.snapshot("agents");
    let out = p.run(&["agent", "update", &id, "-f", file.to_str().unwrap()]);
    assert_rejected(&out, "another agent already has this name");
    assert_eq!(p.snapshot("agents"), before);
}

#[test]
fn agent_update_with_zero_runtime_limit_is_refused() {
    let p = project();
    let id = p.agent("alpha");
    let file = p.file(
        "def.json",
        r#"{"name":"alpha","adapter":"shell","config":{"command":"x","max_turns":0}}"#,
    );
    let before = p.snapshot("agents");
    let out = p.run(&["agent", "update", &id, "-f", file.to_str().unwrap()]);
    assert_rejected(&out, "runtime limits must be positive");
    assert_eq!(p.snapshot("agents"), before);
}

#[test]
fn agent_update_of_a_running_agent_is_refused() {
    let mut p = project();
    let id = p.agent("alpha");
    p.edit_entity("agents", &id, "status: idle", "status: running");
    let file = p.file(
        "def.json",
        r#"{"name":"renamed","adapter":"shell","config":{"command":"x"}}"#,
    );
    let before = p.snapshot("agents");
    let out = p.run(&["agent", "update", &id, "-f", file.to_str().unwrap()]);
    assert_rejected(&out, "running or remote");
    assert_eq!(p.snapshot("agents"), before);
}

#[test]
fn agent_patch_of_a_running_agent_is_refused() {
    let mut p = project();
    let id = p.agent("alpha");
    p.edit_entity("agents", &id, "status: idle", "status: running");
    let file = p.file("patch.json", r#"{"role":"new"}"#);
    let before = p.snapshot("agents");
    let out = p.run(&["agent", "patch", &id, "-f", file.to_str().unwrap()]);
    assert_rejected(&out, "running or remote");
    assert_eq!(p.snapshot("agents"), before);
}

#[test]
fn agent_mutation_of_a_remote_id_is_refused_without_reading_the_store() {
    let p = project();
    p.agent("alpha");
    let file = p.file("patch.json", r#"{"role":"new"}"#);
    let before = p.snapshot("agents");
    for verb in ["update", "patch"] {
        let out = p.run(&["agent", verb, "agt_x@peer", "-f", file.to_str().unwrap()]);
        assert!(out.status.code() == Some(2), "{verb}: {}", stderr(&out));
    }
    assert_eq!(p.snapshot("agents"), before);
}

#[test]
fn agent_update_of_an_unknown_id_fails_without_creating_it() {
    let p = project();
    let read = || p.client_status().agents;
    let before = read();
    let file = p.file(
        "def.json",
        r#"{"name":"ghost","adapter":"shell","config":{"command":"x"}}"#,
    );
    let out = p.run(&["agent", "update", "agt_nope", "-f", file.to_str().unwrap()]);
    assert_eq!(out.status.code(), Some(1), "{}", stderr(&out));
    assert!(
        stderr(&out).contains("Agent not found: agt_nope"),
        "{}",
        stderr(&out)
    );
    assert_eq!(
        read(),
        before,
        "missing-id mutation changed membership or a revision"
    );
}

#[test]
fn agent_update_that_changes_nothing_keeps_imported_whitespace_and_timestamps() {
    let mut p = project();
    let id = p.agent("alpha");
    // An imported definition the normal write path would trim.
    p.edit_entity("agents", &id, "name: alpha", "name: '  padded  '");
    let before = p.snapshot("agents");
    let file = p.file(
        "def.json",
        json!({
            "name": "  padded  ",
            "adapter": "shell",
            "role": "old role",
            "config": p.json(&["agent", "show", &id])["config"],
        })
        .to_string(),
    );
    let out = p.run(&["agent", "update", &id, "-f", file.to_str().unwrap()]);
    assert_success(&out, &["agent", "update"]);
    assert_eq!(p.snapshot("agents"), before);
}

// ── agent patch ────────────────────────────────────────────────────────────

#[test]
fn agent_patch_changes_only_the_named_field() {
    let p = project();
    let id = p.agent("alpha");
    let before = p.json(&["agent", "show", &id]);
    let file = p.file("patch.json", r#"{"role":"patched"}"#);
    p.ok(&["agent", "patch", &id, "-f", file.to_str().unwrap()]);
    let mut expected = before;
    expected["role"] = json!("patched");
    assert_eq!(p.json(&["agent", "show", &id]), expected);
}

#[test]
fn agent_patch_null_removes_an_optional_field() {
    let p = project();
    let id = p.agent("alpha");
    let file = p.file("patch.json", r#"{"role":null,"config":{"max_turns":null}}"#);
    p.ok(&["agent", "patch", &id, "-f", file.to_str().unwrap()]);
    let shown = p.json(&["agent", "show", &id]);
    assert!(shown.get("role").is_none(), "{shown}");
    assert!(shown["config"].get("max_turns").is_none(), "{shown}");
    assert_eq!(shown["config"]["command"], "true", "sibling kept");
}

#[test]
fn agent_patch_replaces_arrays_instead_of_merging_them() {
    let p = project();
    let id = p.agent("alpha");
    let first = p.file("one.json", r#"{"config":{"skills":["a","b","c"]}}"#);
    p.ok(&["agent", "patch", &id, "-f", first.to_str().unwrap()]);
    let second = p.file("two.json", r#"{"config":{"skills":["z"]}}"#);
    p.ok(&["agent", "patch", &id, "-f", second.to_str().unwrap()]);
    assert_eq!(
        p.json(&["agent", "show", &id])["config"]["skills"],
        json!(["z"])
    );
}

#[test]
fn agent_patch_merges_nested_env_objects_recursively() {
    let p = project();
    let id = p.agent("alpha");
    let first = p.file("one.json", r#"{"config":{"env":{"A":"1","B":"2"}}}"#);
    p.ok(&["agent", "patch", &id, "-f", first.to_str().unwrap()]);
    let second = p.file("two.json", r#"{"config":{"env":{"B":null,"C":"3"}}}"#);
    p.ok(&["agent", "patch", &id, "-f", second.to_str().unwrap()]);
    assert_eq!(
        p.json(&["agent", "show", &id])["config"]["env"],
        json!({"A": "1", "C": "3"})
    );
}

#[test]
fn agent_patch_from_yaml_file_applies() {
    let p = project();
    let id = p.agent("alpha");
    let file = p.file("patch.yml", "role: yaml role\nconfig:\n  max_turns: 9\n");
    p.ok(&["agent", "patch", &id, "-f", file.to_str().unwrap()]);
    let shown = p.json(&["agent", "show", &id]);
    assert_eq!(shown["role"], "yaml role");
    assert_eq!(shown["config"]["max_turns"], 9);
}

#[test]
fn agent_patch_from_stdin_applies() {
    let p = project();
    let id = p.agent("alpha");
    let out = p.run_stdin(&["agent", "patch", &id, "-f", "-"], b"role: from stdin\n");
    assert_success(&out, &["agent", "patch", "-f", "-"]);
    assert_eq!(p.json(&["agent", "show", &id])["role"], "from stdin");
}

#[test]
fn agent_patch_rejects_read_only_keys_even_when_equal() {
    let p = project();
    let id = p.agent("alpha");
    let before = p.snapshot("agents");
    for key in ["id", "status", "stats", "capabilities"] {
        let current = p.json(&["agent", "show", &id]);
        let patch = json!({ key: current[key] });
        let file = p.file("patch.json", patch.to_string());
        let out = p.run(&["agent", "patch", &id, "-f", file.to_str().unwrap()]);
        assert_rejected(&out, &format!("{key}: read-only field"));
    }
    assert_eq!(p.snapshot("agents"), before);
}

#[test]
fn agent_patch_rejects_an_unknown_null_instead_of_dropping_it() {
    let p = project();
    let id = p.agent("alpha");
    let before = p.snapshot("agents");
    for body in [r#"{"typo":null}"#, r#"{"config":{"typo":null}}"#] {
        let file = p.file("patch.json", body);
        let out = p.run(&["agent", "patch", &id, "-f", file.to_str().unwrap()]);
        assert_rejected(&out, "unknown field");
    }
    assert_eq!(p.snapshot("agents"), before);
}

#[test]
fn agent_patch_cannot_remove_required_fields() {
    let p = project();
    let id = p.agent("alpha");
    let before = p.snapshot("agents");
    for body in [
        r#"{"name":null}"#,
        r#"{"adapter":null}"#,
        r#"{"config":null}"#,
    ] {
        let file = p.file("patch.json", body);
        let out = p.run(&["agent", "patch", &id, "-f", file.to_str().unwrap()]);
        assert_rejected(&out, "required");
    }
    assert_eq!(p.snapshot("agents"), before);
}

#[test]
fn agent_patch_with_a_wrongly_typed_config_field_is_refused() {
    let p = project();
    let id = p.agent("alpha");
    let before = p.snapshot("agents");
    for (body, error) in [
        (
            r#"{"config":{"max_turns":"many"}}"#,
            "config.max_turns: invalid field type or enum",
        ),
        (
            r#"{"config":{"approval_policy":"sometimes"}}"#,
            "config.approval_policy: invalid field type or enum",
        ),
        (r#"{"role":5}"#, "role: expected a string"),
    ] {
        let file = p.file("patch.json", body);
        let out = p.run(&["agent", "patch", &id, "-f", file.to_str().unwrap()]);
        assert_rejected(&out, error);
    }
    assert_eq!(p.snapshot("agents"), before);
}

#[test]
fn agent_empty_patch_changes_nothing() {
    let p = project();
    let id = p.agent("alpha");
    let before = p.snapshot("agents");
    let file = p.file("patch.json", "{}");
    p.ok(&["agent", "patch", &id, "-f", file.to_str().unwrap()]);
    assert_eq!(p.snapshot("agents"), before);
}

#[test]
fn agent_patch_preserves_runtime_statistics() {
    let mut p = project();
    let id = p.agent("alpha");
    p.edit_entity("agents", &id, "tasks_completed: 0", "tasks_completed: 7");
    let file = p.file("patch.json", r#"{"role":"x"}"#);
    p.ok(&["agent", "patch", &id, "-f", file.to_str().unwrap()]);
    assert_eq!(
        p.json(&["agent", "show", &id])["stats"]["tasks_completed"],
        7
    );
}

#[test]
fn agent_mutation_prints_the_updated_entity_in_the_requested_output_format() {
    let p = project();
    let id = p.agent("alpha");
    let file = p.file("patch.yaml", "role: out\n");
    let as_json = p.ok(&[
        "agent",
        "patch",
        &id,
        "-f",
        file.to_str().unwrap(),
        "--json",
    ]);
    let as_yaml = p.ok(&[
        "agent",
        "patch",
        &id,
        "-f",
        file.to_str().unwrap(),
        "--yaml",
    ]);
    let json: Value = serde_json::from_slice(&as_json.stdout).expect("json");
    let yaml: Value = serde_yaml_ng::from_slice(&as_yaml.stdout).expect("yaml");
    assert_eq!(json, yaml);
}

#[test]
fn agent_mutation_output_format_flag_does_not_choose_the_input_parser() {
    let p = project();
    let id = p.agent("alpha");
    // YAML input with --json output, and JSON input with --yaml output.
    let y = p.file("p.yaml", "role: from yaml\n");
    p.ok(&["agent", "patch", &id, "-f", y.to_str().unwrap(), "--json"]);
    let j = p.file("p.json", r#"{"role":"from json"}"#);
    p.ok(&["agent", "patch", &id, "-f", j.to_str().unwrap(), "--yaml"]);
    assert_eq!(p.json(&["agent", "show", &id])["role"], "from json");
}

// ── input selection and rejection ──────────────────────────────────────────

#[test]
fn input_format_flag_overrides_the_file_extension() {
    let p = project();
    let id = p.agent("alpha");
    // Block-style YAML in a `.json` file: only the override can parse it.
    let file = p.file("patch.json", "role: forced yaml\n");
    p.ok(&[
        "agent",
        "patch",
        &id,
        "-f",
        file.to_str().unwrap(),
        "--input-format",
        "yaml",
    ]);
    assert_eq!(p.json(&["agent", "show", &id])["role"], "forced yaml");
}

#[test]
fn json_extension_selects_the_json_parser_with_no_yaml_fallback() {
    let p = project();
    let id = p.agent("alpha");
    let file = p.file("patch.json", "role: not json\n");
    let before = p.snapshot("agents");
    let out = p.run(&["agent", "patch", &id, "-f", file.to_str().unwrap()]);
    assert_rejected(&out, "invalid JSON");
    assert_eq!(p.snapshot("agents"), before);
}

#[test]
fn explicit_json_input_format_does_not_fall_back_to_yaml() {
    let p = project();
    let id = p.agent("alpha");
    let file = p.file("patch.yaml", "role: yaml only\n");
    let before = p.snapshot("agents");
    let out = p.run(&[
        "agent",
        "patch",
        &id,
        "-f",
        file.to_str().unwrap(),
        "--input-format",
        "json",
    ]);
    assert_rejected(&out, "invalid JSON");
    assert_eq!(p.snapshot("agents"), before);
}

#[test]
fn unknown_extension_with_leading_brace_is_sniffed_as_json() {
    let p = project();
    let id = p.agent("alpha");
    // A surrogate-pair escape is valid JSON but not valid YAML, so only the
    // JSON parser accepts this document.
    let file = p.file("patch.txt", "  \n{\"role\":\"\\ud83d\\ude00 sniffed\"}");
    p.ok(&["agent", "patch", &id, "-f", file.to_str().unwrap()]);
    assert_eq!(p.json(&["agent", "show", &id])["role"], "😀 sniffed");
}

#[test]
fn unknown_extension_without_a_brace_is_sniffed_as_yaml() {
    let p = project();
    let id = p.agent("alpha");
    let file = p.file("patch.txt", "role: sniffed yaml\n");
    p.ok(&["agent", "patch", &id, "-f", file.to_str().unwrap()]);
    assert_eq!(p.json(&["agent", "show", &id])["role"], "sniffed yaml");
}

#[test]
fn mutation_commands_require_the_file_flag() {
    let p = project();
    let id = p.agent("alpha");
    for args in [
        vec!["agent", "update", id.as_str()],
        vec!["agent", "patch", id.as_str()],
        vec!["task", "update", "tsk_x"],
        vec!["task", "patch", "tsk_x"],
        vec!["config", "update"],
        vec!["config", "patch"],
    ] {
        let out = p.run(&args);
        assert!(!out.status.success(), "{args:?}: {}", stdout(&out));
        assert!(
            stderr(&out).contains("--file"),
            "{args:?}: {}",
            stderr(&out)
        );
    }
}

#[test]
fn a_missing_input_file_is_an_io_failure_that_changes_nothing() {
    let p = project();
    let id = p.agent("alpha");
    let before = p.snapshot("agents");
    let out = p.run(&["agent", "patch", &id, "-f", "/nonexistent/nope.json"]);
    assert!(!out.status.success());
    assert!(
        stderr(&out).contains("read mutation input"),
        "{}",
        stderr(&out)
    );
    assert_eq!(p.snapshot("agents"), before);
}

#[test]
fn a_directory_given_as_the_input_file_is_refused() {
    let p = project();
    let id = p.agent("alpha");
    let before = p.snapshot("agents");
    let dir = p.dir.path().to_str().unwrap().to_owned();
    let out = p.run(&["agent", "patch", &id, "-f", &dir]);
    assert_rejected(&out, "regular input file");
    assert_eq!(p.snapshot("agents"), before);
}

/// Inputs every mutation command must reject before touching any state.
fn hostile_inputs() -> Vec<(&'static str, &'static str, Vec<u8>, &'static str)> {
    let deep_json = format!("{}1{}", "[".repeat(80), "]".repeat(80));
    let deep_object = format!("{{\"x\":{}1{}}}", "{\"a\":".repeat(70), "}".repeat(70));
    let oversized = format!("{{\"role\":\"{}\"}}", "x".repeat(1024 * 1024 + 16));
    vec![
        ("empty json", "json", Vec::new(), "invalid JSON"),
        ("truncated json", "json", b"{\"role\":".to_vec(), "invalid JSON"),
        (
            "duplicate json key",
            "json",
            br#"{"role":"a","role":"b"}"#.to_vec(),
            "invalid JSON",
        ),
        (
            "two json documents",
            "json",
            br#"{"role":"a"}{"role":"b"}"#.to_vec(),
            "exactly one JSON document",
        ),
        (
            "json root array",
            "json",
            br#"[{"role":"a"}]"#.to_vec(),
            "expected an object",
        ),
        (
            "json root scalar",
            "json",
            b"\"role\"".to_vec(),
            "expected an object",
        ),
        (
            "json nested too deep",
            "json",
            deep_object.into_bytes(),
            "",
        ),
        ("json array root too deep", "json", deep_json.into_bytes(), ""),
        (
            "oversized json",
            "json",
            oversized.into_bytes(),
            "exceeds 1 MiB",
        ),
        (
            "duplicate yaml key",
            "yaml",
            b"role: a\nrole: b\n".to_vec(),
            "",
        ),
        (
            "explicit yaml tag",
            "yaml",
            b"role: !!str x\n".to_vec(),
            "tags are not allowed",
        ),
        (
            "two yaml documents",
            "yaml",
            b"role: a\n---\nrole: b\n".to_vec(),
            "",
        ),
        (
            "yaml non-string key",
            "yaml",
            b"1: a\n".to_vec(),
            "",
        ),
        (
            "yaml infinity",
            "yaml",
            b"config:\n  max_turns: .inf\n".to_vec(),
            "",
        ),
        ("yaml root sequence", "yaml", b"- role\n".to_vec(), ""),
        (
            "yaml alias bomb",
            "yaml",
            b"a: &a [x, x, x, x]\nb: &b [*a, *a, *a, *a, *a, *a, *a, *a]\nc: &c [*b, *b, *b, *b, *b, *b, *b, *b]\nd: &d [*c, *c, *c, *c, *c, *c, *c, *c]\ne: &e [*d, *d, *d, *d, *d, *d, *d, *d]\nf: &f [*e, *e, *e, *e, *e, *e, *e, *e]\ng: &g [*f, *f, *f, *f, *f, *f, *f, *f]\nh: &h [*g, *g, *g, *g, *g, *g, *g, *g]\nrole: x\n"
                .to_vec(),
            "",
        ),
    ]
}

#[test]
fn hostile_input_is_rejected_by_agent_patch_with_no_state_change() {
    let p = project();
    let id = p.agent("alpha");
    let before = p.snapshot("agents");
    for (case, format, body, needle) in hostile_inputs() {
        let file = p.file(&format!("hostile.{format}"), &body);
        let out = p.run(&["agent", "patch", &id, "-f", file.to_str().unwrap()]);
        assert_eq!(out.status.code(), Some(2), "{case}: {}", stderr(&out));
        assert!(stderr(&out).contains(needle), "{case}: {}", stderr(&out));
        assert_eq!(p.snapshot("agents"), before, "{case} mutated the store");
    }
}

#[test]
fn hostile_input_is_rejected_by_task_update_with_no_state_change() {
    let p = project();
    let id = p.task("t");
    let before = p.snapshot("tasks");
    for (case, format, body, _) in hostile_inputs() {
        let file = p.file(&format!("hostile.{format}"), &body);
        let out = p.run(&["task", "update", &id, "-f", file.to_str().unwrap()]);
        assert_eq!(out.status.code(), Some(2), "{case}: {}", stderr(&out));
        assert_eq!(p.snapshot("tasks"), before, "{case} mutated the store");
    }
}

#[test]
fn hostile_input_is_rejected_by_config_patch_with_no_state_change() {
    let p = project();
    let before = p.config_bytes();
    for (case, format, body, _) in hostile_inputs() {
        let file = p.file(&format!("hostile.{format}"), &body);
        let out = p.run(&["config", "patch", "-f", file.to_str().unwrap()]);
        assert_eq!(out.status.code(), Some(2), "{case}: {}", stderr(&out));
        assert_eq!(p.config_bytes(), before, "{case} mutated config.yml");
    }
}

#[test]
fn oversized_stdin_is_rejected_without_reading_it_all_into_a_mutation() {
    let p = project();
    let id = p.agent("alpha");
    let before = p.snapshot("agents");
    let body = format!("role: {}\n", "x".repeat(2 * 1024 * 1024));
    let out = p.run_stdin(&["agent", "patch", &id, "-f", "-"], body.as_bytes());
    assert_rejected(&out, "<stdin>: document exceeds 1 MiB");
    assert_eq!(p.snapshot("agents"), before);
}

#[test]
fn a_document_at_the_size_limit_is_not_rejected_for_size() {
    let p = project();
    let id = p.agent("alpha");
    // Exactly 1 MiB of valid JSON: accepted by the reader, then refused later
    // by the persisted-size guard — the point is the error is not "exceeds 1 MiB".
    let prefix = r#"{"role":""#;
    let suffix = r#""}"#;
    let fill = "x".repeat(1024 * 1024 - prefix.len() - suffix.len());
    let file = p.file("edge.json", format!("{prefix}{fill}{suffix}"));
    let out = p.run(&["agent", "patch", &id, "-f", file.to_str().unwrap()]);
    assert!(
        !stderr(&out).contains("document exceeds 1 MiB"),
        "exact-limit input rejected as oversized: {}",
        stderr(&out)
    );
}

#[test]
fn error_messages_name_the_input_file_and_never_echo_its_content() {
    let p = project();
    let id = p.agent("alpha");
    let file = p.file("secret.json", r#"{"role":"s3cr3t-token","role":"again"}"#);
    let out = p.run(&["agent", "patch", &id, "-f", file.to_str().unwrap()]);
    assert!(stderr(&out).contains("secret.json"), "{}", stderr(&out));
    assert!(!stderr(&out).contains("s3cr3t-token"), "{}", stderr(&out));
}

// ── publication failure and concurrency ────────────────────────────────────

#[test]
fn agent_patch_that_cannot_publish_reports_failure_and_leaves_the_store_intact() {
    let p = project();
    let id = p.agent("alpha");
    let before = p.snapshot("agents");
    let file = p.file("patch.json", r#"{"role":"blocked"}"#);
    let args = [
        "agent",
        "patch",
        &id,
        "-f",
        file.to_str().expect("input path"),
    ];
    p.refuse_publication("agents");
    let out = p.run(&args);
    p.allow_publication();
    assert!(!out.status.success(), "{}", stdout(&out));
    assert!(!stdout(&out).contains("Updated"), "{}", stdout(&out));
    assert_eq!(p.snapshot("agents"), before);
    // Control: only the fault stopped this command.
    p.ok(&args);
    assert_eq!(p.json(&["agent", "show", &id])["role"], "blocked");
}

#[test]
fn task_update_that_cannot_publish_reports_failure_and_leaves_the_store_intact() {
    let p = project();
    let id = p.task("t");
    let before = p.snapshot("tasks");
    let file = p.file(
        "def.json",
        r#"{"title":"x","description":"y","priority":1}"#,
    );
    let args = [
        "task",
        "update",
        &id,
        "-f",
        file.to_str().expect("input path"),
    ];
    p.refuse_publication("tasks");
    let out = p.run(&args);
    p.allow_publication();
    assert!(!out.status.success(), "{}", stdout(&out));
    assert!(!stdout(&out).contains("Updated"), "{}", stdout(&out));
    assert_eq!(p.snapshot("tasks"), before);
    // Control: only the fault stopped this command.
    p.ok(&args);
    assert_eq!(p.json(&["task", "show", &id])["title"], "x");
}

#[test]
fn config_patch_that_cannot_publish_reports_failure_and_leaves_config_intact() {
    let p = project();
    let before = p.config_bytes();
    let file = p.file("patch.json", r#"{"project":{"description":"blocked"}}"#);
    let args = ["config", "patch", "-f", file.to_str().expect("input path")];
    p.refuse_publication("project_config");
    let out = p.run(&args);
    p.allow_publication();
    assert!(!out.status.success(), "{}", stdout(&out));
    assert!(!stdout(&out).contains("Updated"), "{}", stdout(&out));
    assert_eq!(p.config_bytes(), before);
    // Control: only the fault stopped this command.
    p.ok(&args);
    assert_eq!(p.config_value()["project"]["description"], "blocked");
}

#[test]
fn a_sqlite_mutation_waits_past_busy_timeout_and_commits_once_after_release() {
    let p = project();
    let id = p.agent("alpha");
    let (before, instance) = block_on(async {
        let mut session = p.session().await;
        let before = read_agent(&mut session, &id).await;
        let status = session
            .daemon_status()
            .await
            .expect("initial daemon status");
        (before, status.instance)
    });
    let file = p.file("patch.json", r#"{"role":"after SQLite contention"}"#);
    let args = [
        "agent",
        "patch",
        &id,
        "-f",
        file.to_str().expect("input path"),
    ];
    block_on(sqlite_contended_patch(&p, &id, &args));

    // The refused patch wrote nothing and none of it is still queued: the
    // writer takes one lane's requests in order, so a write left behind would
    // have run before this one.
    p.agent("beta");
    block_on(async {
        let mut session = p.session().await;
        let unchanged = read_agent(&mut session, &id).await;
        assert_eq!(unchanged.entity, before.entity, "a refused patch wrote");
        assert_eq!(unchanged.revision.get(), before.revision.get());
    });

    // The same command again, with the lock released.
    let out = p.ok(&args);
    assert!(
        stdout(&out).contains("Updated agent alpha"),
        "the patch sent again did not report success: {}",
        stdout(&out)
    );

    block_on(async {
        let mut session = p.session().await;
        let after = read_agent(&mut session, &id).await;
        let mut expected = before.entity;
        expected.role = Some("after SQLite contention".to_owned());
        assert_eq!(after.entity, expected, "the patch changes only the role");
        assert_eq!(after.revision.get(), before.revision.get() + 1);
        let status = session
            .daemon_status()
            .await
            .expect("status after contention");
        assert_eq!(
            status.instance, instance,
            "the original daemon is still serving"
        );
        assert_eq!(status.health.expect("owner storage health").writer, None);
    });

    let next = p.file("next.json", r#"{"role":"next write"}"#);
    p.ok(&[
        "agent",
        "patch",
        &id,
        "-f",
        next.to_str().expect("next input path"),
    ]);
    assert_eq!(p.json(&["agent", "show", &id])["role"], "next write");
}

async fn sqlite_contended_patch(p: &Project, id: &str, args: &[&str]) {
    use std::time::Duration;
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
    use tokio::net::UnixListener;
    use tokio::time::timeout;

    const FIXTURE_LIMIT: Duration = Duration::from_secs(10);
    // A fresh autocommit reader verifies the lock and observes committed rows.
    // Reading through the lock holder could hide changes behind its own snapshot.
    let mut lock = tokio::process::Command::new("/usr/bin/python3");
    lock.env_clear()
        .env("HOME", p.dir.path().join("home"))
        .env("TMPDIR", p.dir.path())
        .args(["-I", "-u", "-c", r#"
import json
from pathlib import Path
import sqlite3
import sys

uri = Path(sys.argv[1]).as_uri() + "?mode=rw"
holder = sqlite3.connect(uri, uri=True, timeout=5)
reader = sqlite3.connect(uri, uri=True, timeout=0)

def observe():
    try:
        reader.execute("BEGIN IMMEDIATE")
    except sqlite3.OperationalError as error:
        if error.sqlite_errorcode != sqlite3.SQLITE_BUSY:
            raise
    else:
        reader.rollback()
        raise AssertionError("independent connection acquired the held SQLite write lock")
    row = reader.execute("SELECT * FROM agents WHERE id = ? AND id_form = 0", (sys.argv[2],)).fetchall()
    if len(row) != 1:
        raise AssertionError("expected one inline fixture agent")
    print(json.dumps(row, separators=(",", ":")))

holder.execute("BEGIN IMMEDIATE")
observe()
if sys.stdin.readline() == "observe\n":
    observe()
    sys.stdin.read()
holder.rollback()
"#])
        .arg(daemon::native::data_dir(&p.root()).join("orch.db"))
        .arg(id)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .kill_on_drop(true);
    let mut lock = lock.spawn().expect("spawn SQLite lock holder");
    let mut control = lock.stdin.take().expect("lock control");
    let mut samples = BufReader::new(lock.stdout.take().expect("SQLite row samples")).lines();
    let before = timeout(FIXTURE_LIMIT, samples.next_line())
        .await
        .expect("SQLite lock acquisition deadline")
        .expect("read initial SQLite sample")
        .expect("SQLite lock and row confirmed");

    let daemon = p.daemon.as_ref().expect("fixture daemon");
    let socket = daemon.socket_dir().join("p");
    let listener = UnixListener::bind(&socket).expect("bind fixture observation socket");
    let (sent, submitted) = tokio::sync::oneshot::channel();
    let relay = tokio::spawn(observe_patch_request(
        listener,
        daemon.socket().to_owned(),
        sent,
    ));

    let stdout_path = p.file("patch.stdout", b"");
    let stderr_path = p.file("patch.stderr", b"");
    let mut command = p.command();
    daemon::apply_env(&mut command, &socket, daemon.socket_dir());
    let mut patch = tokio::process::Command::from(command);
    let mut patch = patch
        .args(args)
        .stdin(Stdio::null())
        .stdout(fs::File::create(&stdout_path).expect("patch stdout file"))
        .stderr(fs::File::create(&stderr_path).expect("patch stderr file"))
        .kill_on_drop(true)
        .spawn()
        .expect("spawn the single agent patch");
    let diagnostic = || {
        format!(
            "stdout: {}\nstderr: {}",
            fs::read_to_string(&stdout_path).expect("read patch stdout"),
            fs::read_to_string(&stderr_path).expect("read patch stderr"),
        )
    };
    tokio::select! {
        sent = timeout(FIXTURE_LIMIT, submitted) => {
            sent.expect("patch submission deadline").expect("relay forwards the patch");
        }
        status = patch.wait() => {
            let status = status.expect("wait for patch before submission");
            panic!("patch before submission ({status}) exited {:?}\n{}", status.code(), diagnostic());
        }
    }
    // The observed request has reached the daemon's socket, and a real SQLite
    // transaction already owns the write lock. R26 and R128: the ordinary write
    // still waiting for it is answered `overloaded` and never runs.
    let status = timeout(FIXTURE_LIMIT, patch.wait())
        .await
        .unwrap_or_else(|_| panic!("no answer under the held SQLite lock\n{}", diagnostic()))
        .expect("wait for patch under held SQLite lock");
    assert_eq!(
        status.code(),
        Some(7),
        "patch under held SQLite lock ({status})\n{}",
        diagnostic()
    );
    assert!(
        fs::read_to_string(&stderr_path)
            .expect("read the refusal")
            .contains("storage overloaded"),
        "the refusal is not an overload: {}",
        diagnostic()
    );

    control
        .write_all(b"observe\n")
        .await
        .expect("ask for held row");
    let held = timeout(FIXTURE_LIMIT, samples.next_line())
        .await
        .expect("held SQLite sample deadline")
        .expect("read held SQLite sample")
        .expect("SQLite lock still held");
    assert_eq!(
        held.as_bytes(),
        before.as_bytes(),
        "committed row bytes while locked"
    );
    assert!(
        fs::read(&stdout_path)
            .expect("inspect held stdout")
            .is_empty(),
        "a refused patch reported a result: {}",
        diagnostic()
    );

    drop(control);
    assert!(
        timeout(FIXTURE_LIMIT, lock.wait())
            .await
            .expect("SQLite release deadline")
            .expect("wait for SQLite rollback")
            .success(),
        "lock holder rolled back"
    );
    timeout(FIXTURE_LIMIT, relay)
        .await
        .expect("fixture relay deadline")
        .expect("fixture relay");
}

// Relay the one fixture connection unchanged. Signal only after forwarding the
// actual mutation frame, so CLI startup cannot count toward the lock window.
async fn observe_patch_request(
    listener: tokio::net::UnixListener,
    target: PathBuf,
    sent: tokio::sync::oneshot::Sender<()>,
) {
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
    use tokio::net::UnixStream;

    let (client, _) = listener.accept().await.expect("accept fixture CLI");
    let daemon = UnixStream::connect(target)
        .await
        .expect("connect to fixture daemon");
    let (from_client, mut to_client) = client.into_split();
    let (mut from_daemon, mut to_daemon) = daemon.into_split();
    let requests = async {
        let mut sent = Some(sent);
        let mut lines = BufReader::new(from_client).lines();
        while let Some(line) = lines.next_line().await.expect("read CLI frame") {
            let frame: Value = serde_json::from_str(&line).expect("fixture CLI frame");
            let mutation =
                frame.pointer("/req/op").and_then(Value::as_str) == Some("agent.definition.apply");
            if mutation {
                assert!(sent.is_some(), "the same CLI sent a second mutation");
            }
            to_daemon
                .write_all(line.as_bytes())
                .await
                .expect("forward CLI frame");
            to_daemon
                .write_all(b"\n")
                .await
                .expect("forward frame delimiter");
            if mutation {
                sent.take()
                    .expect("one fixture mutation")
                    .send(())
                    .expect("fixture awaits submission");
            }
        }
        to_daemon
            .shutdown()
            .await
            .expect("finish forwarding CLI frames");
    };
    let replies = async {
        tokio::io::copy(&mut from_daemon, &mut to_client)
            .await
            .expect("forward daemon replies");
        to_client
            .shutdown()
            .await
            .expect("finish forwarding daemon replies");
    };
    tokio::join!(requests, replies);
}

#[test]
fn a_mutation_succeeds_once_the_lock_is_released() {
    let p = project();
    let id = p.agent("alpha");
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .expect("runtime");
    let guard = runtime
        .block_on(orch_infra::storage::fs_utils::mutation_lock(
            &p.store().join(".definition.lock"),
        ))
        .expect("take the lock");
    drop(guard);
    let file = p.file("patch.json", r#"{"role":"after release"}"#);
    p.ok(&["agent", "patch", &id, "-f", file.to_str().unwrap()]);
    assert_eq!(p.json(&["agent", "show", &id])["role"], "after release");
}

#[test]
fn definition_lock_file_is_owner_only() {
    let p = project();
    let id = p.agent("alpha");
    let file = p.file("patch.json", r#"{"role":"x"}"#);
    p.ok(&["agent", "patch", &id, "-f", file.to_str().unwrap()]);
    // The lock that keeps every other writer off the data directory.
    assert_eq!(p.data_mode("orch.lock"), 0o600);
}

#[test]
fn updated_agent_file_is_owner_only() {
    let p = project();
    let id = p.agent("alpha");
    let file = p.file("patch.json", r#"{"role":"x"}"#);
    p.ok(&["agent", "patch", &id, "-f", file.to_str().unwrap()]);
    assert_eq!(p.json(&["agent", "show", &id])["role"], "x");
    p.assert_database_is_owner_only();
}

// ── task update / patch ────────────────────────────────────────────────────

#[test]
fn task_update_replaces_the_definition_and_clears_omitted_labels() {
    let p = project();
    let id = p.task("old title");
    let file = p.file(
        "def.json",
        r#"{"title":"new title","description":"new body","priority":1}"#,
    );
    p.ok(&["task", "update", &id, "-f", file.to_str().unwrap()]);
    let shown = p.json(&["task", "show", &id]);
    assert_eq!(shown["title"], "new title");
    assert_eq!(shown["description"], "new body");
    assert_eq!(shown["priority"], 1);
    assert_eq!(shown["labels"], json!([]));
}

#[test]
fn task_update_from_yaml_stdin_applies() {
    let p = project();
    let id = p.task("t");
    let body =
        b"title: yaml title\ndescription: |\n  line one\n  line two\npriority: 4\nlabels: [x, y]\n";
    let out = p.run_stdin(&["task", "update", &id, "-f", "-"], body);
    assert_success(&out, &["task", "update", "-f", "-"]);
    let shown = p.json(&["task", "show", &id]);
    // The task service trims descriptions on every write path.
    assert_eq!(shown["description"], "line one\nline two");
    assert_eq!(shown["labels"], json!(["x", "y"]));
}

#[test]
fn task_update_requires_title_description_and_priority() {
    for (case, body) in [
        ("no title", r#"{"description":"d","priority":2}"#),
        ("no description", r#"{"title":"t","priority":2}"#),
        ("no priority", r#"{"title":"t","description":"d"}"#),
        (
            "blank title",
            r#"{"title":" ","description":"d","priority":2}"#,
        ),
    ] {
        let p = project();
        let id = p.task("t");
        let before = p.snapshot("tasks");
        let file = p.file("def.json", body);
        let out = p.run(&["task", "update", &id, "-f", file.to_str().unwrap()]);
        assert_eq!(out.status.code(), Some(2), "{case}: {}", stderr(&out));
        assert_eq!(p.snapshot("tasks"), before, "{case}");
    }
}

#[test]
fn task_mutation_rejects_priority_outside_one_to_four() {
    let p = project();
    let id = p.task("t");
    let before = p.snapshot("tasks");
    for priority in ["0", "5", "-1", "2.5", "\"high\""] {
        let body = format!(r#"{{"priority":{priority}}}"#);
        let file = p.file("patch.json", body);
        let out = p.run(&["task", "patch", &id, "-f", file.to_str().unwrap()]);
        assert_rejected(&out, "priority");
    }
    assert_eq!(p.snapshot("tasks"), before);
}

#[test]
fn task_mutation_rejects_non_string_labels() {
    let p = project();
    let id = p.task("t");
    let before = p.snapshot("tasks");
    for body in [
        r#"{"labels":[1]}"#,
        r#"{"labels":"a"}"#,
        r#"{"labels":{"a":1}}"#,
    ] {
        let file = p.file("patch.json", body);
        let out = p.run(&["task", "patch", &id, "-f", file.to_str().unwrap()]);
        assert_rejected(&out, "labels");
    }
    assert_eq!(p.snapshot("tasks"), before);
}

fn assert_task_mutation_rejects_reserved_label(verb: &str, label: &str) {
    let p = project();
    let id = p.task("local task");
    let before = p.snapshot("tasks");
    let config_before = p.config_bytes();
    let mut body = if verb == "update" {
        json!({"title": "changed", "description": "changed body", "priority": 4})
    } else {
        json!({"title": "changed"})
    };
    body["labels"] = json!(["benign", label]);
    let out = p.run_stdin(&["task", verb, &id, "-f", "-"], body.to_string().as_bytes());
    assert_rejected(&out, "labels");
    assert_eq!(p.snapshot("tasks"), before);
    assert_eq!(p.config_bytes(), config_before);
}

#[test]
fn task_patch_rejects_remote_control_labels_without_changing_the_store() {
    for label in ["remote-ctl:x", "remote-ctl:"] {
        assert_task_mutation_rejects_reserved_label("patch", label);
    }
}

#[test]
fn task_patch_rejects_execution_labels_without_changing_the_store() {
    for label in ["exec:x", "exec:"] {
        assert_task_mutation_rejects_reserved_label("patch", label);
    }
}

#[test]
fn task_update_rejects_remote_control_labels_without_changing_the_store() {
    for label in ["remote-ctl:x", "remote-ctl:"] {
        assert_task_mutation_rejects_reserved_label("update", label);
    }
}

#[test]
fn task_update_rejects_execution_labels_without_changing_the_store() {
    for label in ["exec:x", "exec:"] {
        assert_task_mutation_rejects_reserved_label("update", label);
    }
}

#[test]
fn task_mutations_accept_benign_labels_including_similar_names() {
    let p = project();
    let id = p.task("local task");
    let labels = json!([
        "ordinary",
        "remote-ctl",
        "exec",
        "remote-ctl-other:x",
        "my-exec:x"
    ]);
    let patch = p.file("patch.json", json!({"labels": labels}).to_string());
    p.ok(&["task", "patch", &id, "-f", patch.to_str().unwrap()]);
    assert_eq!(p.json(&["task", "show", &id])["labels"], labels);

    let update = p.file(
        "definition.yaml",
        "title: updated\ndescription: body\npriority: 2\nlabels: [ordinary, remote-ctl, exec, remote-ctl-other:x, my-exec:x]\n",
    );
    p.ok(&["task", "update", &id, "-f", update.to_str().unwrap()]);
    assert_eq!(p.json(&["task", "show", &id])["labels"], labels);
}

#[test]
fn task_update_accepts_its_own_full_show_output() {
    let p = project();
    let id = p.task("t");
    let before = p.snapshot("tasks");
    let shown = p.ok(&["task", "show", &id, "--json"]).stdout;
    let file = p.file("show.json", shown);
    p.ok(&["task", "update", &id, "-f", file.to_str().unwrap()]);
    assert_eq!(p.snapshot("tasks"), before);
}

#[test]
fn task_update_rejects_a_changed_status_echo() {
    let p = project();
    let id = p.task("t");
    let mut shown = p.json(&["task", "show", &id]);
    shown["status"] = json!("done");
    let file = p.file("show.json", shown.to_string());
    let before = p.snapshot("tasks");
    let out = p.run(&["task", "update", &id, "-f", file.to_str().unwrap()]);
    assert_rejected(&out, "status: read-only field");
    assert_eq!(p.snapshot("tasks"), before);
}

#[test]
fn task_patch_rejects_read_only_keys_even_when_equal() {
    let p = project();
    let id = p.task("t");
    let before = p.snapshot("tasks");
    for key in ["id", "status", "attempts", "created_at", "depends_on"] {
        let current = p.json(&["task", "show", &id]);
        let file = p.file("patch.json", json!({ key: current[key] }).to_string());
        let out = p.run(&["task", "patch", &id, "-f", file.to_str().unwrap()]);
        assert_rejected(&out, &format!("{key}: read-only field"));
    }
    assert_eq!(p.snapshot("tasks"), before);
}

#[test]
fn task_patch_rejects_unknown_nulls_and_nulls_on_required_fields() {
    let p = project();
    let id = p.task("t");
    let before = p.snapshot("tasks");
    for (body, error) in [
        (r#"{"typo":null}"#, "typo: unknown field"),
        (
            r#"{"title":null}"#,
            "expected title, description, priority and valid labels",
        ),
        (
            r#"{"description":null}"#,
            "expected title, description, priority and valid labels",
        ),
        (
            r#"{"priority":null}"#,
            "expected title, description, priority and valid labels",
        ),
    ] {
        let file = p.file("patch.json", body);
        let out = p.run(&["task", "patch", &id, "-f", file.to_str().unwrap()]);
        assert_rejected(&out, error);
    }
    assert_eq!(p.snapshot("tasks"), before);
}

#[test]
fn task_patch_changes_one_field_and_keeps_the_rest() {
    let p = project();
    let id = p.task("keep me");
    let file = p.file("patch.json", r#"{"priority":4}"#);
    p.ok(&["task", "patch", &id, "-f", file.to_str().unwrap()]);
    let shown = p.json(&["task", "show", &id]);
    assert_eq!(shown["priority"], 4);
    assert_eq!(shown["title"], "keep me");
    assert_eq!(shown["labels"], json!(["a", "b"]));
}

#[test]
fn task_patch_replaces_labels_wholesale() {
    let p = project();
    let id = p.task("t");
    let file = p.file("patch.yaml", "labels: [only]\n");
    p.ok(&["task", "patch", &id, "-f", file.to_str().unwrap()]);
    assert_eq!(p.json(&["task", "show", &id])["labels"], json!(["only"]));
}

#[test]
fn task_patch_null_labels_clears_them() {
    let p = project();
    let id = p.task("t");
    let file = p.file("patch.json", r#"{"labels":null}"#);
    p.ok(&["task", "patch", &id, "-f", file.to_str().unwrap()]);
    assert_eq!(p.json(&["task", "show", &id])["labels"], json!([]));
}

#[test]
fn task_patch_does_not_append_or_touch_attachments() {
    let p = project();
    let id = p.task("t");
    let file = p.file("patch.json", r#"{"attachments":[]}"#);
    let before = p.snapshot("tasks");
    let out = p.run(&["task", "patch", &id, "-f", file.to_str().unwrap()]);
    assert_rejected(&out, "attachments: read-only field");
    assert_eq!(p.snapshot("tasks"), before);
}

#[test]
fn task_mutation_of_an_in_progress_task_is_refused() {
    let mut p = project();
    let id = p.task("t");
    p.edit_entity("tasks", &id, "status: todo", "status: in_progress");
    let file = p.file("patch.json", r#"{"title":"changed"}"#);
    let before = p.snapshot("tasks");
    for verb in ["patch", "update"] {
        let out = p.run(&["task", verb, &id, "-f", file.to_str().unwrap()]);
        assert!(!out.status.success(), "{verb}: {}", stdout(&out));
    }
    assert_eq!(p.snapshot("tasks"), before);
}

#[test]
fn task_mutation_of_a_remote_controlled_task_is_refused() {
    let mut p = project();
    let id = p.task("t");
    p.edit_entity("tasks", &id, "- a\n", "- remote-ctl:controller\n");
    let file = p.file("patch.json", r#"{"title":"changed"}"#);
    let before = p.snapshot("tasks");
    let out = p.run(&["task", "patch", &id, "-f", file.to_str().unwrap()]);
    assert_rejected(&out, "remote-controlled");
    assert_eq!(p.snapshot("tasks"), before);
}

#[test]
fn task_mutation_that_changes_nothing_keeps_bytes_and_updated_at() {
    let mut p = project();
    let id = p.task("t");
    p.edit_entity(
        "tasks",
        &id,
        "description: old body",
        "description: '  padded body  '",
    );
    let before = p.snapshot("tasks");
    let current = p.json(&["task", "show", &id]);
    let same = json!({
        "title": current["title"],
        "description": current["description"],
        "priority": current["priority"],
        "labels": current["labels"],
    });
    let file = p.file("same.json", same.to_string());
    p.ok(&["task", "update", &id, "-f", file.to_str().unwrap()]);
    assert_eq!(p.snapshot("tasks"), before);
}

#[test]
fn task_mutation_that_changes_something_advances_updated_at() {
    let p = project();
    let id = p.task("t");
    let before = p.json(&["task", "show", &id])["updated_at"].clone();
    let file = p.file("patch.json", r#"{"title":"changed"}"#);
    p.ok(&["task", "patch", &id, "-f", file.to_str().unwrap()]);
    let after = p.json(&["task", "show", &id])["updated_at"].clone();
    assert_ne!(before, after);
}

#[test]
fn task_mutation_of_an_unknown_id_fails_without_creating_it() {
    let p = project();
    let read = || p.client_status().tasks;
    let before = read();
    let file = p.file(
        "def.json",
        r#"{"title":"x","description":"y","priority":1}"#,
    );
    let out = p.run(&["task", "update", "tsk_nope", "-f", file.to_str().unwrap()]);
    assert_eq!(out.status.code(), Some(1), "{}", stderr(&out));
    assert!(
        stderr(&out).contains("Task not found: tsk_nope"),
        "{}",
        stderr(&out)
    );
    assert_eq!(
        read(),
        before,
        "missing-id mutation changed membership or a revision"
    );
}

#[test]
fn task_mutation_keeps_unicode_and_yaml_special_text_intact() {
    let p = project();
    let id = p.task("t");
    for title in ["null", "yes", "key: value", "emoji 🚀 ünï", "line1\nline2"] {
        let body = json!({"title": title, "description": "d", "priority": 2});
        let file = p.file("def.json", body.to_string());
        p.ok(&["task", "update", &id, "-f", file.to_str().unwrap()]);
        assert_eq!(p.json(&["task", "show", &id])["title"], title);
    }
}

// ── config update / patch ──────────────────────────────────────────────────

#[test]
fn config_patch_sets_a_nested_key_and_keeps_the_others() {
    let p = project();
    let before = p.config_value();
    let file = p.file(
        "patch.json",
        r#"{"scheduling":{"max_concurrent_agents":3}}"#,
    );
    p.ok(&["config", "patch", "-f", file.to_str().unwrap()]);
    let after = p.config_value();
    assert_eq!(after["scheduling"]["max_concurrent_agents"], 3);
    assert_eq!(
        after["scheduling"]["poll_interval_ms"],
        before["scheduling"]["poll_interval_ms"]
    );
    assert_eq!(after["project"], before["project"]);
}

#[test]
fn config_patch_from_yaml_stdin_applies() {
    let p = project();
    let out = p.run_stdin(
        &["config", "patch", "-f", "-"],
        b"project:\n  description: from stdin\n",
    );
    assert_success(&out, &["config", "patch", "-f", "-"]);
    assert_eq!(p.config_value()["project"]["description"], "from stdin");
}

#[test]
fn config_patch_null_on_a_default_backed_key_removes_it_and_get_shows_the_default() {
    let mut p = project();
    let set = p.file("set.json", r#"{"scheduling":{"max_concurrent_agents":3}}"#);
    p.ok(&["config", "patch", "-f", set.to_str().unwrap()]);
    assert_eq!(row_value(&p.stored_config(), "run_cap"), Some("3"));
    let clear = p.file(
        "clear.json",
        r#"{"scheduling":{"max_concurrent_agents":null}}"#,
    );
    // Complete-ness is only required of `update`; a patch may drop a key whose
    // default then shows through.
    let out = p.run(&["config", "patch", "-f", clear.to_str().unwrap()]);
    assert_success(&out, &["config", "patch"]);
    // The row goes, and the definition and `get` both show the default.
    assert_eq!(row_value(&p.stored_config(), "run_cap"), None);
    assert_eq!(p.config_value()["scheduling"]["max_concurrent_agents"], 6);
    let got = p.json(&["config", "get", "scheduling.max_concurrent_agents"]);
    assert_eq!(got["value"], json!(6));
}

#[test]
fn config_patch_preserves_unknown_extension_keys() {
    let mut p = project();
    p.store_legacy_config(r#"{"x-team":{"flag":true}}"#);
    let before = p.config_bytes();
    // An extension key is inert in 1.1: no patch writes it.
    let ext = p.file("ext.json", r#"{"x-team":{"flag":false}}"#);
    let out = p.run(&["config", "patch", "-f", ext.to_str().expect("input path")]);
    assert_rejected(&out, "config key x-team: not a setting known to 1.1");
    assert_eq!(p.config_bytes(), before);
    let other = p.file("other.json", r#"{"project":{"description":"d"}}"#);
    p.ok(&["config", "patch", "-f", other.to_str().unwrap()]);
    assert_eq!(p.config_value()["project"]["description"], "d");
    assert_eq!(p.legacy_config(), json!({"x-team": {"flag": true}}));
}

#[test]
fn config_update_with_the_current_full_config_changes_nothing() {
    let p = project();
    let before = p.config_bytes();
    let file = p.file("full.json", p.config_value().to_string());
    let out = p.run(&["config", "update", "-f", file.to_str().unwrap()]);
    assert_success(&out, &["config", "update"]);
    assert_eq!(p.config_bytes(), before);
}

#[test]
fn config_update_replaces_the_whole_document_and_drops_omitted_extensions() {
    let mut p = project();
    p.store_legacy_config(r#"{"x-team":{"flag":true}}"#);
    let described = p.file("described.json", r#"{"project":{"description":"old"}}"#);
    p.ok(&[
        "config",
        "patch",
        "-f",
        described.to_str().expect("input path"),
    ]);
    let mut full = p.config_value();
    full["project"]
        .as_object_mut()
        .expect("config object")
        .remove("description");
    full["project"]["name"] = json!("renamed");
    let file = p.file("full.yaml", serde_yaml_ng::to_string(&full).unwrap());
    p.ok(&["config", "update", "-f", file.to_str().unwrap()]);
    let after = p.config_value();
    assert_eq!(after["project"]["name"], "renamed");
    assert!(after["project"]["description"].is_null(), "{after}");
    assert!(after.get("x-team").is_none(), "{after}");
    // The definition never holds the extension, and replacing it leaves the
    // imported row alone.
    assert_eq!(p.legacy_config(), json!({"x-team": {"flag": true}}));
}

#[test]
fn config_update_keeps_a_literal_null_in_an_extension_value() {
    let mut p = project();
    p.store_legacy_config(r#"{"x-ext":{"explicit":null}}"#);
    let mut full = p.config_value();
    full["x-ext"] = json!({"explicit": null});
    let with_extension = p.file("extension.json", full.to_string());
    let before = p.config_bytes();
    let out = p.run(&[
        "config",
        "update",
        "-f",
        with_extension.to_str().expect("input path"),
    ]);
    assert_rejected(&out, "config key x-ext: not a setting known to 1.1");
    assert_eq!(p.config_bytes(), before);
    full.as_object_mut().expect("config object").remove("x-ext");
    full["project"]["description"] = json!("updated");
    let file = p.file("full.json", full.to_string());
    p.ok(&["config", "update", "-f", file.to_str().unwrap()]);
    assert_eq!(p.config_value()["project"]["description"], "updated");
    assert_eq!(p.legacy_config(), json!({"x-ext": {"explicit": null}}));
}

#[test]
fn config_update_missing_a_required_section_is_refused() {
    let p = project();
    let before = p.config_bytes();
    let file = p.file("partial.json", r#"{"project":{"name":"only"}}"#);
    let out = p.run(&["config", "update", "-f", file.to_str().unwrap()]);
    assert_rejected(
        &out,
        "the definition leaves out scheduling.max_concurrent_agents",
    );
    assert_eq!(p.config_bytes(), before);
}

#[test]
fn config_update_with_an_empty_object_is_refused() {
    let p = project();
    let before = p.config_bytes();
    let file = p.file("empty.json", "{}");
    let out = p.run(&["config", "update", "-f", file.to_str().unwrap()]);
    assert_rejected(
        &out,
        "the definition leaves out scheduling.max_concurrent_agents",
    );
    assert_eq!(p.config_bytes(), before);
}

#[test]
fn config_patch_with_a_wrongly_typed_known_field_is_refused() {
    let p = project();
    let before = p.config_bytes();
    for body in [
        r#"{"scheduling":{"max_concurrent_agents":"six"}}"#,
        r#"{"scheduling":{"max_concurrent_agents":-1}}"#,
        r#"{"scheduling":{"poll_interval_ms":1.5}}"#,
        r#"{"scheduling":5}"#,
        r#"{"project":{"description":7}}"#,
        r#"{"defaults":{"agent":{"approval_policy":"sometimes"}}}"#,
    ] {
        let file = p.file("patch.json", body);
        let out = p.run(&["config", "patch", "-f", file.to_str().unwrap()]);
        assert_eq!(out.status.code(), Some(2), "{body}: {}", stderr(&out));
        assert_eq!(p.config_bytes(), before, "{body}");
    }
}

/// Settings that give a later patch stored rows to leave alone.
const SEED: &str = r#"{"project":{"description":"seeded"},"defaults":{"task":{"priority":2}},"scheduling":{"max_concurrent_agents":3,"poll_interval_ms":1234}}"#;

/// Patch [`SEED`] in and return the stored rows. They must hold it, which also
/// shows that `stored_config` reads what `config patch` writes.
fn seeded_config(p: &mut Project) -> Vec<Record> {
    let file = p.file("seed.json", SEED);
    p.ok(&["config", "patch", "-f", file.to_str().expect("seed path")]);
    let rows = p.stored_config();
    assert_eq!(
        [
            "project.name",
            "project.description",
            "defaults.task.priority",
            "run_cap",
            "scheduling.poll_interval_ms",
        ]
        .map(|key| (key, row_value(&rows, key))),
        [
            ("project.name", Some(r#""up""#)),
            ("project.description", Some(r#""seeded""#)),
            ("defaults.task.priority", Some("2")),
            ("run_cap", Some("3")),
            ("scheduling.poll_interval_ms", Some("1234")),
        ],
        "the seeded config rows"
    );
    rows
}

#[test]
fn empty_config_patch_does_not_rewrite_config_yml() {
    let mut p = project();
    let rows = seeded_config(&mut p);
    let before = p.config_bytes();
    let file = p.file("patch.json", "{}");
    // Sent twice: the repeat writes nothing either.
    for _ in 0..2 {
        p.ok(&["config", "patch", "-f", file.to_str().expect("patch path")]);
    }
    assert_eq!(p.config_bytes(), before);
    assert_eq!(p.stored_config(), rows, "a stored config row changed");
}

#[test]
fn config_patch_that_restates_current_values_does_not_rewrite_config_yml() {
    let mut p = project();
    // A no-op must leave the stored rows alone: their revisions do not move.
    let rows = seeded_config(&mut p);
    let before = p.config_bytes();
    for body in [
        r#"{"project":{"name":"up"}}"#,
        // The patch that stored the rows, sent again.
        SEED,
        // What is unset stays without a row.
        r#"{"prompt":{"template":null}}"#,
    ] {
        let file = p.file("patch.json", body);
        p.ok(&["config", "patch", "-f", file.to_str().expect("patch path")]);
    }
    assert_eq!(p.config_bytes(), before);
    assert_eq!(p.stored_config(), rows, "a stored config row changed");
}

#[test]
fn config_file_stays_owner_only_after_a_patch() {
    let p = project();
    let file = p.file("patch.json", r#"{"project":{"description":"perm"}}"#);
    p.ok(&["config", "patch", "-f", file.to_str().unwrap()]);
    assert_eq!(p.config_value()["project"]["description"], "perm");
    p.assert_database_is_owner_only();
}

#[test]
fn config_mutation_prints_the_resulting_config_in_the_requested_format() {
    let p = project();
    let file = p.file("patch.json", r#"{"project":{"description":"shown"}}"#);
    let out = p.ok(&["config", "patch", "-f", file.to_str().unwrap(), "--yaml"]);
    let printed: Value = serde_yaml_ng::from_slice(&out.stdout).expect("yaml");
    assert_eq!(printed["project"]["description"], "shown");
}

#[test]
fn config_mutation_outside_a_project_fails_and_creates_no_store() {
    let dir = tempfile::tempdir().expect("tempdir");
    assert!(
        !dir.path()
            .ancestors()
            .any(|d| d.join(".orchestry").is_dir())
    );
    fs::create_dir_all(dir.path().join("home")).unwrap();
    let file = dir.path().join("patch.json");
    fs::write(&file, r#"{"project":{"description":"x"}}"#).unwrap();
    let mut command = Command::cargo_bin("orch").unwrap();
    daemon::switch_fixture::apply_paths(&mut command, dir.path());
    let out = command
        .current_dir(dir.path())
        .env("HOME", dir.path().join("home"))
        .env(
            "ORCHESTRY_GLOBAL_CONFIG_PATH",
            dir.path().join("home/global.yml"),
        )
        .env("PATH", "/usr/bin:/bin")
        .env("NO_COLOR", "1")
        .args(["config", "patch", "-f"])
        .arg(&file)
        .stdin(Stdio::null())
        .output()
        .unwrap();
    assert!(!out.status.success());
    assert!(!Path::new(&dir.path().join(".orchestry")).exists());
}

#[test]
fn config_patch_null_for_a_whole_default_backed_section_falls_back_to_defaults() {
    let mut p = project();
    let section = p.file("section.json", r#"{"project":null}"#);
    let before = p.config_bytes();
    let out = p.run(&[
        "config",
        "patch",
        "-f",
        section.to_str().expect("input path"),
    ]);
    assert_rejected(&out, "config key project: a parent is not assigned itself");
    assert_eq!(p.config_bytes(), before);
    // Naming the settings under it is how a section goes back to its defaults.
    let leaves = p.file(
        "leaves.json",
        r#"{"project":{"name":null,"description":null}}"#,
    );
    p.ok(&[
        "config",
        "patch",
        "-f",
        leaves.to_str().expect("input path"),
    ]);
    assert_eq!(row_value(&p.stored_config(), "project.name"), None);
    assert_eq!(p.config_value()["project"]["name"], "my-project");
    let got = p.json(&["config", "get", "project.name"]);
    assert_eq!(got["value"], json!("my-project"));
}

#[test]
fn updated_task_file_is_owner_only() {
    let p = project();
    let id = p.task("t");
    let file = p.file("patch.json", r#"{"title":"changed"}"#);
    p.ok(&["task", "patch", &id, "-f", file.to_str().unwrap()]);
    assert_eq!(p.json(&["task", "show", &id])["title"], "changed");
    p.assert_database_is_owner_only();
}
