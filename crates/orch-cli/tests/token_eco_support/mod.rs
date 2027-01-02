//! Shared harness for the token-eco external CLI tests (T1).
//!
//! Everything here is hermetic: a throwaway project, a throwaway `HOME`, a
//! private `ORCHESTRY_GLOBAL_CONFIG_PATH`, and a `PATH` that holds only
//! recording wrappers around the repository's fake agent CLIs plus `/usr/bin`
//! and `/bin`. No real AI CLI can be reached.
#![allow(dead_code, reason = "each test binary uses a subset")]

use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};

use orch_core::store::{
    Caller, Entity, EntityKind, Filter, Lane, PageRequest, Principal, Storage, StorageExt,
};
use orch_domain::RunStatus;
use orch_infra::data_dir::{DataDir, Holder, LockKind};
use orch_infra::sqlite::{SqliteStorage, StorageOptions};

/// One `orch` binary under test.
#[derive(Clone, Debug)]
pub struct Reader {
    pub name: &'static str,
    pub bin: PathBuf,
}

pub fn new_reader() -> Reader {
    Reader {
        name: "new",
        bin: PathBuf::from(env!("CARGO_BIN_EXE_orch")),
    }
}

/// The baseline (`d8c2319`) binary, when the harness supplies one.
///
/// `ORCH_T1_REQUIRE_OLD=1` turns "absent" into a failure so the matrix
/// harness cannot silently skip the old-reader half.
pub fn old_reader() -> Option<Reader> {
    match std::env::var_os("ORCH_T1_OLD_BIN") {
        Some(bin) => {
            let bin = PathBuf::from(bin);
            assert!(bin.is_file(), "ORCH_T1_OLD_BIN {bin:?} is not a file");
            Some(Reader { name: "old", bin })
        }
        None => {
            assert!(
                std::env::var_os("ORCH_T1_REQUIRE_OLD").is_none(),
                "ORCH_T1_REQUIRE_OLD is set but ORCH_T1_OLD_BIN is not"
            );
            eprintln!("SKIPPED: ORCH_T1_OLD_BIN not set; old-reader cells did not run");
            None
        }
    }
}

#[derive(Debug, Clone)]
pub struct Out {
    pub code: i32,
    pub stdout: String,
    pub stderr: String,
}

impl Out {
    pub fn ok(&self) -> bool {
        self.code == 0
    }
    pub fn all(&self) -> String {
        format!("{}{}", self.stdout, self.stderr)
    }
}

// The shared test-daemon helper (`tests/common/daemon.rs`).
#[path = "../common/daemon.rs"]
pub mod daemon;
use daemon::TestDaemon;

/// One disposable project plus its private home, fake-agent `PATH` and
/// recording directory.
pub struct Sandbox {
    /// Dropped first: stopped, with a process-table check, before the project
    /// directory it serves is removed. `None` only for a sandbox that has not
    /// yet adopted a daemon ([`Sandbox::new`]); every `orch` command but
    /// `init` is a daemon client since S2a-cli, so a sandbox that runs one
    /// needs [`Sandbox::new_owned`].
    daemon: Option<TestDaemon>,
    _parent: tempfile::TempDir,
    /// Always `<canonical tmp>/proj`, so the project name in a prompt is stable.
    pub project: PathBuf,
    pub home: tempfile::TempDir,
    pub bin: tempfile::TempDir,
    pub rec: tempfile::TempDir,
}

/// CLI name -> (fixture script, capture stdin?). Pi keeps stdin open for its
/// RPC session, so capturing to EOF would deadlock.
const FAKES: [(&str, &str, bool); 6] = [
    ("claude", "claude", true),
    ("codex", "codex", true),
    ("opencode", "opencode", true),
    ("grok", "grok", true),
    ("agy", "agy", true),
    ("cursor-agent", "cursor-agent", true),
];

fn fixtures() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../../fixtures/fake-agents")
}

fn write_script(path: &Path, body: &str) {
    fs::write(path, body).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(path, fs::Permissions::from_mode(0o755)).unwrap();
    }
}

impl Sandbox {
    /// A fresh initialised project **without a daemon**. `init` always runs
    /// with `init_reader`.
    ///
    /// Every other `orch` command is a daemon client since S2a-cli, so a test
    /// that goes on to run one (including `orch run` / `orch serve --once`)
    /// needs [`Sandbox::new_owned`] instead. This constructor exists for the
    /// rare fixture that wants a bare initialised project (for example, to
    /// exercise the "no daemon running" exit 7) or that starts a foreground
    /// `orch serve` / `orch run --watch` itself, which *is* a daemon start and
    /// must not also own this one.
    pub fn new(init_reader: &Reader) -> Sandbox {
        Self::new_with_init_args(init_reader, &["init"])
    }

    pub fn new_with_init_args(init_reader: &Reader, args: &[&str]) -> Sandbox {
        let parent = daemon::native::scratch(".tmp");
        let project = parent.path().canonicalize().unwrap().join("proj");
        let home = daemon::native::scratch(".tmp");
        daemon::native::prepare(&project, home.path());
        let sb = Sandbox {
            daemon: None,
            _parent: parent,
            project,
            home,
            bin: daemon::native::scratch(".tmp"),
            rec: daemon::native::scratch(".tmp"),
        };
        sb.install_fakes();
        let out = sb.run(init_reader, args, None);
        assert!(out.ok(), "init failed: {}", out.all());
        sb
    }

    /// [`Sandbox::new`] plus an explicit test daemon on an isolated short
    /// socket. The daemon gets the sandbox's fake-agent `PATH` and recording
    /// directory, so an agent it spawns after the CLI cutover finds the same
    /// fakes the CLI used to.
    pub fn new_owned(init_reader: &Reader) -> Sandbox {
        Self::new_owned_with_version(init_reader, "2.1.2")
    }

    /// [`Sandbox::new_owned`] whose daemon (the process that spawns agents and
    /// probes their CLI) sees the fake CLIs at `version`. A version is a
    /// property of the *daemon's* environment now, not of the CLI command.
    ///
    /// The project's retry back-off is set to 1 ms: `orch run <id>` on a task
    /// that is still inside its (default 10 s) back-off window is refused as
    /// "not eligible for launch", and these fixtures re-run failed tasks
    /// immediately.
    pub fn new_owned_with_version(init_reader: &Reader, version: &str) -> Sandbox {
        let mut sb = Sandbox::new(init_reader);
        sb.start_daemon(version);
        let out = sb.run(
            init_reader,
            &["config", "set", "scheduling.retry_base_delay_ms", "1"],
            None,
        );
        assert!(out.ok(), "retry back-off: {}", out.all());
        sb
    }

    pub fn start_daemon(&mut self, version: &str) {
        let path = std::ffi::OsString::from(format!("{}:/usr/bin:/bin", self.bin.path().display()));
        let path = PathBuf::from(path);
        self.daemon = Some(TestDaemon::start_with_env(
            &self.project,
            self.home.path(),
            &[
                ("PATH", path.as_path()),
                ("ORCH_T1_REC", self.rec.path()),
                ("ORCH_FAKE_VERSION", Path::new(version)),
            ],
        ));
    }

    /// Stop the sandbox's daemon (process table checked) and leave none, for a
    /// fixture that then starts a foreground `serve` / `run --watch` (itself a
    /// daemon start) on its own socket.
    pub fn stop_daemon(&mut self) {
        self.daemon
            .take()
            .expect("this sandbox owns a daemon")
            .shutdown();
    }

    /// Stop the daemon (process table checked), run `edit` on the quiescent
    /// project, and start a fresh daemon that reads what `edit` wrote. For
    /// state a test writes by hand under `.orchestry/`: a running daemon owns
    /// it and would not see the edit.
    pub fn with_daemon_stopped(&mut self, edit: impl FnOnce()) {
        self.daemon
            .take()
            .expect("this sandbox owns a daemon")
            .shutdown();
        edit();
        self.start_daemon("2.1.2");
    }

    /// The inert `legacy.config` row the import keeps for the configuration
    /// keys 1.1 does not name, read through the typed store while no daemon
    /// holds the database. A fresh daemon is started again afterwards.
    pub fn extension_keys(&mut self) -> serde_json::Value {
        let project = self.project.clone();
        let mut row = None;
        self.with_daemon_stopped(|| {
            row = Some(stored_entity(&project, EntityKind::Config, "legacy.config"));
        });
        let Some(Entity::Config(row)) = row else {
            panic!("legacy.config is not a configuration row");
        };
        serde_json::from_str(&row.value).expect("unknown keys as JSON")
    }

    fn install_fakes(&self) {
        let fx = fixtures();
        for (cli, script, capture) in FAKES {
            let real = fx.join(script);
            let body = format!(
                "#!/bin/sh\n\
                 rec=\"${{ORCH_T1_REC:?}}\"\n\
                 real='{real}'\n\
                 for a in \"$@\"; do case \"$a\" in --version)\n\
                   printf '%s\\n' --version >> \"$rec/{cli}.helpers\"; exec \"$real\" \"$@\";; esac; done\n\
                 if [ '{cli}' = opencode ] && [ \"$1\" = run ] && [ \"$2\" = --help ]; then\n\
                   printf '%s\\n' 'run --help' >> \"$rec/{cli}.helpers\"\n\
                   printf '%s\\n' '  --model, -m string   Model in the format provider/model#variant'; exit 0; fi\n\
                 n=$(ls \"$rec\" | grep -c '^{cli}\\.[0-9]*\\.argv$')\n\
                 printf '%s\\0' \"$@\" > \"$rec/{cli}.$n.argv\"\n\
                 {capture}\n\
                 exec \"$real\" \"$@\" < \"$rec/{cli}.$n.stdin\"\n",
                real = real.display(),
                cli = cli,
                capture = if capture {
                    format!("cat > \"$rec/{cli}.$n.stdin\"")
                } else {
                    format!(": > \"$rec/{cli}.$n.stdin\"")
                },
            );
            write_script(&self.bin.path().join(cli), &body);
        }
        // pi: record argv only, then become the fake (it owns its stdin).
        let real = fx.join("pi");
        write_script(
            &self.bin.path().join("pi"),
            &format!(
                "#!/bin/sh\nrec=\"${{ORCH_T1_REC:?}}\"\n\
                 for a in \"$@\"; do case \"$a\" in --version) exec '{r}' \"$@\";; esac; done\n\
                 n=$(ls \"$rec\" | grep -c '^pi\\.[0-9]*\\.argv$')\n\
                 printf '%s\\0' \"$@\" > \"$rec/pi.$n.argv\"\nexec '{r}' \"$@\"\n",
                r = real.display()
            ),
        );
    }

    pub fn root(&self) -> PathBuf {
        self.project.join(".orchestry")
    }

    pub fn agents_dir(&self) -> PathBuf {
        self.root().join("agents")
    }

    pub fn command(&self, reader: &Reader) -> Command {
        let mut c = Command::new(&reader.bin);
        c.current_dir(&self.project)
            .env_clear()
            .env(
                "ORCHESTRY_GLOBAL_CONFIG_PATH",
                self.home.path().join("global.yml"),
            )
            .env(
                "PATH",
                format!("{}:/usr/bin:/bin", self.bin.path().display()),
            )
            .env("ORCH_T1_REC", self.rec.path())
            .env("NO_COLOR", "1")
            .env("EDITOR", "false")
            .env("ORCH_FAKE_VERSION", "2.1.2");
        daemon::native::apply(&mut c, &self.project, self.home.path());
        if let Some(daemon) = &self.daemon {
            daemon.apply(&mut c);
        }
        c
    }

    pub fn run(&self, reader: &Reader, args: &[&str], stdin: Option<&str>) -> Out {
        self.run_env(reader, args, stdin, &[])
    }

    /// Like [`Sandbox::run`] with extra environment variables (for example a
    /// different `ORCH_FAKE_VERSION` for the fake CLIs).
    pub fn run_env(
        &self,
        reader: &Reader,
        args: &[&str],
        stdin: Option<&str>,
        env: &[(&str, &str)],
    ) -> Out {
        let mut cmd = self.command(reader);
        cmd.envs(env.iter().copied());
        cmd.args(args).stdout(Stdio::piped()).stderr(Stdio::piped());
        cmd.stdin(if stdin.is_some() {
            Stdio::piped()
        } else {
            Stdio::null()
        });
        let mut child = cmd.spawn().expect("spawn orch");
        if let Some(text) = stdin {
            child
                .stdin
                .take()
                .unwrap()
                .write_all(text.as_bytes())
                .unwrap();
        }
        let out = child.wait_with_output().expect("wait orch");
        Out {
            code: out.status.code().unwrap_or(-1),
            stdout: String::from_utf8_lossy(&out.stdout).into_owned(),
            stderr: String::from_utf8_lossy(&out.stderr).into_owned(),
        }
    }

    pub fn read_json(&self, args: &[&str]) -> serde_json::Value {
        let mut command = Vec::with_capacity(args.len() + 1);
        command.push("--json");
        command.extend_from_slice(args);
        let out = self.run(&new_reader(), &command, None);
        assert!(out.ok(), "{args:?}: {}", out.all());
        serde_json::from_str(&out.stdout).expect("CLI JSON")
    }

    pub fn client<T>(
        &self,
        request: impl AsyncFnOnce(&mut orch_client::protocol3::ordinary::OrdinarySession) -> T,
    ) -> T {
        daemon::native::with_client(
            &self.project,
            self.daemon.as_ref().expect("project daemon").socket(),
            request,
        )
    }

    pub fn agent_snapshot(&self, id: &str) -> serde_json::Value {
        use orch_proto::{bounded::Id, ops::args::AgentGetArgs};
        let cli = self.read_json(&["agent", "show", id]);
        assert_eq!(cli["id"], id);
        let row = self.client(async |client| {
            client
                .agent_get(AgentGetArgs {
                    id: Id::new(id).expect("agent id"),
                    effective: false,
                })
                .await
                .expect("versioned agent")
        });
        assert_eq!(
            serde_json::to_value(&row.agent.entity).expect("agent JSON"),
            cli
        );
        serde_json::json!(row.agent)
    }

    pub fn update_fields(
        &self,
        args: serde_json::Value,
    ) -> Result<orch_client::protocol3::ordinary::AuthoredAgent3, orch_client::ClientError> {
        use orch_client::protocol3::ordinary::KeyedReply;
        use orch_proto::{ops::args::AgentUpdateFieldsArgs, v3::key::RequestKey};
        use std::sync::atomic::{AtomicU64, Ordering};

        static NEXT: AtomicU64 = AtomicU64::new(0);
        let args: AgentUpdateFieldsArgs = serde_json::from_value(args).expect("typed agent update");
        let serial = NEXT.fetch_add(1, Ordering::Relaxed);
        let key =
            RequestKey::new(format!("seventh-agent-update-{serial}")).expect("valid request key");
        match self.client(async |client| client.agent_update_fields(args, key, None).await)? {
            KeyedReply::Applied(result) => Ok(result),
            _ => panic!("fresh request key returned a replay"),
        }
    }

    pub fn check_adapter_switch(
        &self,
        id: &str,
        adapter: &str,
        model: Option<&str>,
        diagnostics: &[&str],
    ) {
        use orch_proto::error::Execution;
        use serde_json::json;

        let before = self.agent_snapshot(id);
        assert_eq!(before["adapter"], "claude");
        assert!(
            before["config"]["effort"].is_string(),
            "fixture requires stored effort"
        );
        let model_patch = model.map_or_else(|| json!("clear"), |model| json!({"set": model}));
        let mut args = json!({"id": id, "adapter": adapter, "model": model_patch});
        let refusal = self
            .update_fields(args.clone())
            .expect_err("incompatible effort");
        let orch_client::ClientError::Remote(body) = refusal else {
            panic!("expected adapter validator's refusal: {refusal}");
        };
        assert_eq!(body.execution, Execution::NotExecuted);
        let text = body.message.as_str();
        for needle in diagnostics {
            assert!(text.contains(needle), "message lacks `{needle}`: {text}");
        }
        assert_eq!(self.agent_snapshot(id), before);

        args["effort"] = json!("clear");
        let applied = self
            .update_fields(args)
            .expect("atomic adapter switch and clear");
        let after = self.agent_snapshot(id);
        assert_eq!(after, json!(applied.agent));
        assert_eq!(after["adapter"], adapter);
        assert_eq!(after["config"]["model"], json!(model));
        assert!(after["config"]["effort"].is_null());
        assert!(
            after["revision"].as_u64().expect("new revision")
                > before["revision"].as_u64().expect("old revision")
        );
    }

    pub fn add_agent(&self, name: &str, adapter: &str, flags: &[&str]) -> String {
        let mut args = vec!["agent", "add", name, "--adapter", adapter, "--quiet"];
        if adapter == "shell" {
            args.extend(["--command", "printf shell-ok"]);
        }
        args.extend_from_slice(flags);
        let out = self.run(&new_reader(), &args, None);
        assert!(out.ok(), "{args:?}: {}", out.all());
        out.stdout.trim().to_owned()
    }

    /// Every file under `agents/`, sorted, as `(name, bytes)`.
    pub fn agent_bytes(&self) -> Vec<(String, Vec<u8>)> {
        let mut files: Vec<_> = fs::read_dir(self.agents_dir())
            .unwrap()
            .map(|e| e.unwrap().path())
            .filter(|p| p.is_file())
            .map(|p| {
                (
                    p.file_name().unwrap().to_string_lossy().into_owned(),
                    fs::read(&p).unwrap(),
                )
            })
            .collect();
        files.sort();
        files
    }

    /// Create an agent holding `effort`. This workspace's binary authors it
    /// and the typed row is read back. The baseline reader keeps 1.0 files, so
    /// there the value is injected into the definition and the index cache.
    /// A stored value no validator accepts has to be imported instead.
    pub fn seed_agent(
        &self,
        reader: &Reader,
        name: &str,
        adapter: &str,
        model: Option<&str>,
        effort: Option<&str>,
    ) -> String {
        let mut args = vec![
            "agent",
            "add",
            name,
            "--adapter",
            adapter,
            "--workspace-mode",
            "shared",
            "--quiet",
        ];
        if adapter == "shell" {
            args.extend(["--command", "printf shell-ok"]);
        }
        if let Some(m) = model {
            args.extend(["--model", m]);
        }
        let authored = effort.filter(|_| reader.name == "new");
        if let Some(effort) = authored {
            args.extend(["--effort", effort]);
        }
        let out = self.run(reader, &args, None);
        assert!(out.ok(), "agent add failed: {}", out.all());
        let id = out.stdout.trim().to_owned();
        if let Some(effort) = effort {
            if authored.is_some() {
                let row = self.agent_snapshot(&id);
                assert_eq!(row["config"]["effort"], effort, "{row}");
            } else {
                self.inject_effort(&id, effort);
            }
        }
        id
    }

    pub fn inject_effort(&self, id: &str, effort: &str) {
        let path = self.agents_dir().join(format!("{id}.yml"));
        let mut doc: serde_yaml_ng::Value =
            serde_yaml_ng::from_str(&fs::read_to_string(&path).unwrap()).unwrap();
        doc["config"]["effort"] = serde_yaml_ng::Value::String(effort.to_owned());
        fs::write(&path, serde_yaml_ng::to_string(&doc).unwrap()).unwrap();

        let index = self.agents_dir().join("_index.json");
        let mut entries: serde_json::Value =
            serde_json::from_slice(&fs::read(&index).unwrap()).unwrap();
        for entry in entries.as_array_mut().unwrap() {
            if entry["id"] == id {
                entry["config"]["effort"] = serde_json::Value::String(effort.to_owned());
            }
        }
        fs::write(&index, serde_json::to_vec_pretty(&entries).unwrap()).unwrap();
    }

    /// Argv of every recorded fake-CLI invocation named `cli`, in order,
    /// excluding `--version`/`--help` probes (which are never recorded).
    pub fn recorded(&self, cli: &str) -> Vec<Vec<String>> {
        let mut found: Vec<(usize, Vec<String>)> = fs::read_dir(self.rec.path())
            .unwrap()
            .filter_map(|e| {
                let name = e.unwrap().file_name().to_string_lossy().into_owned();
                let rest = name.strip_prefix(&format!("{cli}."))?;
                let n: usize = rest.strip_suffix(".argv")?.parse().ok()?;
                let raw = fs::read(self.rec.path().join(&name)).unwrap();
                let args = raw
                    .split(|b| *b == 0)
                    .filter(|part| !part.is_empty())
                    .map(|part| String::from_utf8_lossy(part).into_owned())
                    .collect();
                Some((n, args))
            })
            .collect();
        found.sort();
        found.into_iter().map(|(_, args)| args).collect()
    }

    /// The `--version` and `run --help` invocations of the fake `opencode`
    /// since the last [`Sandbox::clear_helpers`]. `init` probes the version,
    /// so a test clears the log right before the action it looks at.
    pub fn helpers(&self) -> Vec<String> {
        match fs::read_to_string(self.rec.path().join("opencode.helpers")) {
            Ok(log) => log.lines().map(str::to_owned).collect(),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Vec::new(),
            Err(error) => panic!("helper log: {error}"),
        }
    }

    pub fn clear_helpers(&self) {
        match fs::remove_file(self.rec.path().join("opencode.helpers")) {
            Ok(()) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => panic!("helper log: {error}"),
        }
    }

    /// No `opencode` helper process was started since the log was cleared. The
    /// same wrapper is then run as a helper, to show that the log catches one.
    pub fn assert_no_helper(&self) {
        assert_eq!(
            self.helpers(),
            Vec::<String>::new(),
            "an opencode helper process was started"
        );
        for args in [&["--version"][..], &["run", "--help"][..]] {
            let status = Command::new(self.bin.path().join("opencode"))
                .args(args)
                .env_clear()
                .env("PATH", "/usr/bin:/bin")
                .env("ORCH_T1_REC", self.rec.path())
                .env("ORCH_FAKE_VERSION", "2.1.2")
                .stdin(Stdio::null())
                .stdout(Stdio::null())
                .status()
                .expect("run the fake opencode");
            assert!(status.success(), "{args:?}: {status}");
        }
        assert_eq!(
            self.helpers(),
            ["--version", "run --help"],
            "the helper log misses a helper"
        );
        self.clear_helpers();
    }

    pub fn recorded_stdin(&self, cli: &str, n: usize) -> Option<String> {
        fs::read_to_string(self.rec.path().join(format!("{cli}.{n}.stdin"))).ok()
    }
}

/// `project`'s database, opened as its owner. The caller holds no daemon on
/// the project.
fn open_stored(project: &Path) -> (SqliteStorage, Caller) {
    let holder = Holder {
        kind: LockKind::Import,
        pid: std::process::id(),
        started_at: "synthetic".into(),
        binary_version: "test".into(),
        executable: "synthetic typed observer".into(),
    };
    let data = DataDir::acquire(&daemon::native::data_dir(project), &holder)
        .expect("a database no daemon holds");
    let caller = Caller {
        project: fs::read_to_string(project.join(".orch-project"))
            .expect("project pointer")
            .trim_end_matches('\n')
            .to_owned(),
        principal: Principal::Owner {
            identity: "local_owner".into(),
        },
    };
    let storage = SqliteStorage::open(std::sync::Arc::new(data), StorageOptions::default())
        .expect("typed storage");
    (storage, caller)
}

fn typed_runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("typed storage runtime")
}

/// The statuses of the stored runs of task `task`. The caller holds no daemon
/// on the project.
pub fn stored_run_statuses(project: &Path, task: &str) -> Vec<RunStatus> {
    typed_runtime().block_on(async {
        let (storage, caller) = open_stored(project);
        let view = storage.read(caller).await.expect("typed read");
        let filter = Filter::Runs {
            task: Some(task.to_owned()),
            agent: None,
            finished_since: None,
        };
        let page = view
            .list(&filter, &PageRequest::default())
            .await
            .expect("typed runs");
        assert!(page.next_cursor.is_none(), "more runs than one page");
        drop(view);
        storage.close().await.expect("close storage");
        page.items
            .into_iter()
            .map(|record| match record.entity {
                Entity::Run(run) => run.status,
                other => panic!("not a run row: {other:?}"),
            })
            .collect()
    })
}

/// One row of `project`'s database, read through the typed store. The caller
/// holds no daemon on the project: nothing may act on the row first.
pub fn stored_entity(project: &Path, kind: EntityKind, id: &str) -> Entity {
    typed_runtime().block_on(async {
        let (storage, caller) = open_stored(project);
        let view = storage.read(caller).await.expect("typed read");
        let record = view
            .get(kind, id)
            .await
            .expect("typed row")
            .unwrap_or_else(|| panic!("no row `{id}`"));
        drop(view);
        storage.close().await.expect("close storage");
        record.entity
    })
}

/// Replace the stored model of agent `id` while no daemon holds the database.
/// Authoring refuses an effort on a model the table does not know, so a test
/// that needs that state writes the row.
pub fn store_agent_model(project: &Path, id: &str, model: &str) {
    typed_runtime().block_on(async {
        let (storage, caller) = open_stored(project);
        let view = storage.read(caller.clone()).await.expect("typed read");
        let record = view
            .get(EntityKind::Agent, id)
            .await
            .expect("typed row")
            .unwrap_or_else(|| panic!("no agent `{id}`"));
        drop(view);
        let Entity::Agent(mut agent) = record.entity else {
            panic!("`{id}` is not an agent row");
        };
        agent.config.model = Some(model.to_owned());
        let revision = record.revision;
        storage
            .transaction(caller, Lane::Entities, move |unit| {
                unit.update(Entity::Agent(agent), revision).map(drop)
            })
            .await
            .expect("write the agent row");
        storage.close().await.expect("close storage");
    });
}

/// The CLI executable name an adapter spawns.
pub fn cli_of(adapter: &str) -> &'static str {
    match adapter {
        "claude" => "claude",
        "codex" => "codex",
        "opencode" => "opencode",
        "antigravity" => "agy",
        "pi" => "pi",
        "grok" => "grok",
        "cursor" => "cursor-agent",
        _ => "",
    }
}
